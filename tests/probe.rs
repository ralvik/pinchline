//! Body probe contract.
//!
//! Everything goes through `pinchline::probe::probe` and is judged against the probe's own rules,
//! not against how any one JSON library behaves.

use std::borrow::Cow;

use pinchline::probe::{Error, Probe, probe};
use proptest::prelude::*;
use serde_json::Value;

// ---------------------------------------------------------------- helpers

/// The probe of a body that must be accepted.
fn accepted(body: &[u8]) -> Probe<'_> {
    probe(body).unwrap_or_else(|_| {
        panic!(
            "expected the body to be accepted: {}",
            String::from_utf8_lossy(body)
        )
    })
}

fn assert_rejected(body: &[u8]) {
    assert_eq!(
        probe(body),
        Err(Error),
        "expected the body to be rejected: {}",
        String::from_utf8_lossy(body)
    );
}

/// `(model, stream)` of an accepted body, with the model as an owned string.
fn fields(body: &[u8]) -> (Option<String>, Option<bool>) {
    let p = accepted(body);
    (p.model.map(Cow::into_owned), p.stream)
}

/// Nesting depth far beyond any recursion limit of a recursive-descent parser.
const DEEP: usize = 100_000;

// ---------------------------------------------------------------- corpus: accepted shapes

#[test]
fn probe_corpus_empty_object_has_neither_field() {
    assert_eq!(fields(b"{}"), (None, None));
}

#[test]
fn probe_corpus_simple_object_with_both_fields() {
    assert_eq!(
        fields(br#"{"model":"llama-3","stream":true}"#),
        (Some("llama-3".to_owned()), Some(true))
    );
    assert_eq!(
        fields(br#"{"stream":false,"model":"m"}"#),
        (Some("m".to_owned()), Some(false)),
        "field order does not matter"
    );
}

#[test]
fn probe_corpus_each_field_may_be_absent() {
    assert_eq!(fields(br#"{"model":"m"}"#), (Some("m".to_owned()), None));
    assert_eq!(fields(br#"{"stream":true}"#), (None, Some(true)));
    assert_eq!(fields(br#"{"stream":false}"#), (None, Some(false)));
    assert_eq!(fields(br#"{"other":1}"#), (None, None));
}

#[test]
fn probe_corpus_null_is_the_same_as_absent() {
    // `null` is not a wrong type, it is an absent field.
    assert_eq!(fields(br#"{"model":null}"#), (None, None));
    assert_eq!(fields(br#"{"stream":null}"#), (None, None));
    assert_eq!(
        fields(br#"{"model":null,"stream":null,"x":1}"#),
        (None, None)
    );
    assert_eq!(
        fields(br#"{"model":"m","stream":null}"#),
        (Some("m".to_owned()), None)
    );
}

#[test]
fn probe_corpus_json_whitespace_is_allowed_around_every_token() {
    let body = b" \t\r\n{ \n\"model\"\t: \r\n\"m\" ,\n \"stream\" :\ttrue \n} \r\n\t ";
    assert_eq!(fields(body), (Some("m".to_owned()), Some(true)));
}

#[test]
fn probe_corpus_a_key_is_matched_case_sensitively() {
    // `Model` and `STREAM` are other keys, which the probe skips; the engines are case sensitive
    // too.
    assert_eq!(
        fields(br#"{"Model":"m","STREAM":true,"Stream":true}"#),
        (None, None)
    );
    // And so they do not collide with the real ones.
    assert_eq!(
        fields(br#"{"Model":"x","model":"y"}"#),
        (Some("y".to_owned()), None)
    );
}

#[test]
fn probe_corpus_an_escaped_spelling_of_a_key_is_that_key() {
    // The engines decode keys, so the proxy must read the same field they do.
    assert_eq!(
        fields(br#"{"\u006dodel":"m"}"#),
        (Some("m".to_owned()), None)
    );
    assert_eq!(fields(br#"{"s\u0074ream":true}"#), (None, Some(true)));
}

#[test]
fn probe_corpus_fields_nested_in_other_values_do_not_count() {
    assert_eq!(
        fields(br#"{"x":{"model":"inner","stream":true},"y":[{"model":"m"}]}"#),
        (None, None)
    );
    assert_eq!(
        fields(br#"{"x":{"model":"inner"},"model":"outer"}"#),
        (Some("outer".to_owned()), None)
    );
}

#[test]
fn probe_corpus_unknown_fields_of_every_type_are_skipped() {
    let body = br#"{
        "a": null, "b": true, "c": false, "d": 0, "e": -12, "f": 3.25e-7, "g": 1E+9,
        "h": "text with \"escapes\" and \u00e9 and \ud83d\ude00",
        "i": [], "j": [1, "two", [3, [4]], {"k": null}],
        "l": {}, "m": {"n": {"o": [true, false, null]}},
        "model": "m", "stream": true
    }"#;
    assert_eq!(fields(body), (Some("m".to_owned()), Some(true)));
}

// RFC 8259 gives numbers a grammar and no range, and the engines' parsers accept `1e999`, so the
// probe must not refuse a body for a number it only skips. In a field it reads, a number is the
// wrong type like any other.
#[test]
fn probe_corpus_a_number_outside_the_f64_range_is_skipped_like_any_other_value() {
    assert_eq!(fields(br#"{"a":1e999}"#), (None, None));
    assert_eq!(
        fields(br#"{"model":"m","big":-3E63133105065817178,"nested":[{"x":1E400}],"stream":true}"#),
        (Some("m".to_owned()), Some(true))
    );
    assert_rejected(br#"{"model":1e999}"#);
    assert_rejected(br#"{"stream":1e999}"#);
}

#[test]
fn probe_corpus_a_large_messages_field_is_skipped() {
    let mut messages = String::from("[");
    for i in 0..20_000 {
        if i > 0 {
            messages.push(',');
        }
        messages.push_str(r#"{"role":"user","content":"hello \"world\" \u00e9"}"#);
    }
    messages.push(']');
    assert!(
        messages.len() > 1_000_000,
        "a megabyte-sized messages array"
    );

    let before = format!(r#"{{"messages":{messages},"model":"m","stream":true}}"#);
    assert_eq!(
        fields(before.as_bytes()),
        (Some("m".to_owned()), Some(true))
    );
    let after = format!(r#"{{"model":"m","stream":false,"messages":{messages}}}"#);
    assert_eq!(
        fields(after.as_bytes()),
        (Some("m".to_owned()), Some(false))
    );
}

// ---------------------------------------------------------------- corpus: wrong types, top levels

#[test]
fn probe_corpus_a_wrong_type_for_model_is_an_error() {
    for value in [
        "1",
        "-1.5",
        "true",
        "false",
        "[]",
        r#"["m"]"#,
        "{}",
        r#"{"a":1}"#,
    ] {
        assert_rejected(format!(r#"{{"model":{value}}}"#).as_bytes());
    }
}

#[test]
fn probe_corpus_a_wrong_type_for_stream_is_an_error() {
    for value in [
        "0",
        "1",
        "-1",
        "1.5",
        r#""true""#,
        r#""false""#,
        r#""""#,
        "[]",
        "[true]",
        "{}",
        r#"{"a":true}"#,
    ] {
        assert_rejected(format!(r#"{{"stream":{value}}}"#).as_bytes());
    }
}

#[test]
fn probe_corpus_a_wrong_type_is_an_error_even_next_to_a_valid_field() {
    assert_rejected(br#"{"model":"m","stream":"yes"}"#);
    assert_rejected(br#"{"model":7,"stream":true}"#);
}

#[test]
fn probe_corpus_a_duplicate_model_or_stream_key_is_an_error() {
    assert_rejected(br#"{"model":"a","model":"b"}"#);
    assert_rejected(br#"{"model":"a","model":"a"}"#);
    assert_rejected(br#"{"stream":true,"stream":false}"#);
    assert_rejected(br#"{"stream":true,"stream":true}"#);
    // Whatever sits between the two, and whatever is in between.
    assert_rejected(br#"{"model":"a","x":[1,2],"model":"b"}"#);
    assert_rejected(br#"{"stream":false,"x":{"y":1},"stream":true}"#);
}

#[test]
fn probe_corpus_a_duplicate_key_is_an_error_even_when_a_value_is_null() {
    // `null` is an absent field, but the key was still written twice: the engine and the
    // proxy could pick different values.
    assert_rejected(br#"{"model":null,"model":"b"}"#);
    assert_rejected(br#"{"model":"a","model":null}"#);
    assert_rejected(br#"{"model":null,"model":null}"#);
    assert_rejected(br#"{"stream":null,"stream":true}"#);
    assert_rejected(br#"{"stream":true,"stream":null}"#);
}

#[test]
fn probe_corpus_two_spellings_of_one_key_are_a_duplicate() {
    assert_rejected(br#"{"model":"a","\u006dodel":"b"}"#);
    assert_rejected(br#"{"stream":true,"s\u0074ream":false}"#);
}

#[test]
fn probe_corpus_a_duplicate_of_an_unrelated_key_is_not_an_error() {
    // Only `model` and `stream` matter; the engine decides about the rest.
    assert_eq!(
        fields(br#"{"x":1,"x":2,"model":"m"}"#),
        (Some("m".to_owned()), None)
    );
}

#[test]
fn probe_corpus_the_top_level_must_be_an_object() {
    for body in [
        r#"["m",true]"#,
        r#"["m"]"#,
        "[]",
        "[null,null]",
        r#""model""#,
        r#""{}""#,
        "0",
        "42",
        "true",
        "false",
        "null",
    ] {
        assert_rejected(body.as_bytes());
    }
}

#[test]
fn probe_corpus_an_empty_or_blank_body_is_an_error() {
    assert_rejected(b"");
    assert_rejected(b" ");
    assert_rejected(b"   ");
    assert_rejected(b"\n");
    assert_rejected(b" \t\r\n ");
}

#[test]
fn probe_corpus_bytes_after_the_object_are_an_error() {
    assert_rejected(br#"{"model":"m"}x"#);
    assert_rejected(br#"{"model":"m"} x"#);
    assert_rejected(br#"{"model":"m"}{}"#);
    assert_rejected(br#"{"model":"m"} {"model":"m"}"#);
    assert_rejected(br#"{"model":"m"}}"#);
    assert_rejected(br#"{"model":"m"},"#);
    assert_rejected(b"{}\0");
    // Only whitespace may follow.
    assert_eq!(
        fields(b"{\"model\":\"m\"} \r\n\t "),
        (Some("m".to_owned()), None)
    );
}

#[test]
fn probe_corpus_truncated_or_malformed_json_is_an_error() {
    for body in [
        "{",
        r#"{"model""#,
        r#"{"model":"#,
        r#"{"model":"m"#,
        r#"{"model":"m""#,
        r#"{"model":"m","#,
        r#"{"model":"m",}"#,
        r#"{,"model":"m"}"#,
        r#"{"model" "m"}"#,
        r#"{model:"m"}"#,
        r"{'model':'m'}",
        r#"{"model":"m" "stream":true}"#,
        r#"{"x":[1,2}"#,
        r#"{"x":[1,2],}"#,
        r#"{"x":01}"#,
        r#"{"x":+1}"#,
        r#"{"x":.5}"#,
        r#"{"x":NaN}"#,
        r#"{"x":Infinity}"#,
        r#"{"x":tru}"#,
        r#"{"x":nul}"#,
        r#"{"x":"a\qb"}"#,
        r#"{"x":"\u12"}"#,
        r#"{"x":"\u12g4"}"#,
        r#"{"x":1} // comment"#,
        r#"{/* c */"x":1}"#,
    ] {
        assert_rejected(body.as_bytes());
    }
}

#[test]
fn probe_corpus_a_raw_control_character_in_a_string_is_an_error() {
    assert_rejected(b"{\"model\":\"a\nb\"}");
    assert_rejected(b"{\"model\":\"a\tb\"}");
    assert_rejected(b"{\"x\":\"a\x01b\",\"model\":\"m\"}");
    assert_rejected(b"{\"a\nb\":1}");
}

#[test]
fn probe_corpus_only_the_four_json_whitespace_bytes_are_whitespace() {
    assert_rejected(b"\x0b{}");
    assert_rejected(b"\x0c{}");
    assert_rejected(b"{}\x0b");
    assert_rejected("\u{a0}{}".as_bytes());
    assert_rejected("{\u{2003}}".as_bytes());
    assert_rejected(b"{\"model\":\x0c\"m\"}");
}

// ---------------------------------------------------------------- corpus: UTF-8

#[test]
fn probe_corpus_a_utf8_byte_order_mark_is_an_error() {
    // RFC 8259 section 8.1: a parser MAY ignore a BOM, and the proxy must not read what the
    // engine might not.
    assert_rejected(b"\xef\xbb\xbf{\"model\":\"m\"}");
    assert_rejected(b"\xef\xbb\xbf{}");
}

#[test]
fn probe_corpus_invalid_utf8_is_an_error_wherever_it_is() {
    // In the field that is read.
    assert_rejected(b"{\"model\":\"\xff\"}");
    // In a field that is only skipped: the skipper does not validate, so the probe must.
    assert_rejected(b"{\"x\":\"\xff\",\"model\":\"m\"}");
    assert_rejected(b"{\"model\":\"m\",\"x\":\"a\xc3\"}");
    assert_rejected(b"{\"x\":[\"ok\",\"\x80\"],\"model\":\"m\"}");
    // In a key.
    assert_rejected(b"{\"\xfe\":1,\"model\":\"m\"}");
    // Truncated, overlong, surrogate and out-of-range encodings.
    assert_rejected(b"{\"x\":\"\xe2\x82\"}");
    assert_rejected(b"{\"x\":\"\xc0\xaf\"}");
    assert_rejected(b"{\"x\":\"\xed\xa0\x80\"}");
    assert_rejected(b"{\"x\":\"\xf4\x90\x80\x80\"}");
    // Outside any string.
    assert_rejected(b"{\"model\":\"m\"}\xff");
}

#[test]
fn probe_corpus_valid_multibyte_utf8_is_accepted_everywhere() {
    let body = "{\"x\":\"caf\u{e9} \u{1f600}\",\"mod\u{e9}l\":1,\"model\":\"\u{4e2d}\u{6587}\"}";
    assert_eq!(
        fields(body.as_bytes()),
        (Some("\u{4e2d}\u{6587}".to_owned()), None)
    );
}

// ---------------------------------------------------------------- corpus: escapes and Cow

#[test]
fn probe_corpus_a_model_without_escapes_is_borrowed_from_the_body() {
    let body = br#"{"model":"llama-3.1-8b","stream":false}"#;
    let probed = accepted(body);
    let Some(Cow::Borrowed(model)) = probed.model else {
        panic!(
            "a model without escapes must borrow, got {:?}",
            probed.model
        );
    };
    assert_eq!(model, "llama-3.1-8b");
    let range = body.as_ptr_range();
    assert!(
        range.contains(&model.as_ptr()),
        "the borrowed text must be a slice of the body"
    );
}

#[test]
fn probe_corpus_a_non_ascii_model_without_escapes_is_borrowed() {
    let body = "{\"model\":\"\u{4e2d}\u{6587}-\u{e9}\"}".as_bytes();
    assert!(matches!(accepted(body).model, Some(Cow::Borrowed(_))));
}

#[test]
fn probe_corpus_a_model_with_escapes_is_owned_and_decoded() {
    let table: [(&[u8], &str); 8] = [
        (br#"{"model":"a\"b"}"#, "a\"b"),
        (br#"{"model":"a\\b"}"#, "a\\b"),
        (br#"{"model":"a\/b"}"#, "a/b"),
        (br#"{"model":"a\nb"}"#, "a\nb"),
        (br#"{"model":"a\tb\r\u0008\f"}"#, "a\tb\r\u{8}\u{c}"),
        (br#"{"model":"\u00e9"}"#, "\u{e9}"),
        (br#"{"model":"\ud83d\ude00"}"#, "\u{1f600}"),
        (br#"{"model":"\u0041\u0042"}"#, "AB"),
    ];
    for (body, expected) in table {
        let probed = accepted(body);
        match probed.model {
            Some(Cow::Owned(model)) => assert_eq!(model, expected, "{body:?}"),
            other => panic!("an escaped model must be owned, got {other:?} for {body:?}"),
        }
    }
}

#[test]
fn probe_corpus_a_model_that_is_only_an_escape_is_decoded() {
    assert_eq!(
        fields(br#"{"model":"\u006d"}"#),
        (Some("m".to_owned()), None)
    );
}

// ---------------------------------------------------------------- corpus: depth

/// `{"messages":` + `open` x `DEEP` + `close` x `DEEP` + `,"model":"m"}`.
fn deeply_nested(open: &[u8], close: &[u8], tail: &[u8]) -> Vec<u8> {
    let mut body = Vec::with_capacity(DEEP * (open.len() + close.len()) + 64);
    body.extend_from_slice(br#"{"messages":"#);
    for _ in 0..DEEP {
        body.extend_from_slice(open);
    }
    body.extend_from_slice(b"1");
    for _ in 0..DEEP {
        body.extend_from_slice(close);
    }
    body.extend_from_slice(tail);
    body
}

#[test]
fn probe_corpus_deep_array_nesting_in_an_unknown_field_is_not_a_recursion_error() {
    let body = deeply_nested(b"[", b"]", br#","model":"m","stream":true}"#);
    assert_eq!(fields(&body), (Some("m".to_owned()), Some(true)));
}

#[test]
fn probe_corpus_deep_object_nesting_in_an_unknown_field_is_not_a_recursion_error() {
    let body = deeply_nested(br#"{"a":"#, b"}", br#","model":"m"}"#);
    assert_eq!(fields(&body), (Some("m".to_owned()), None));
}

#[test]
fn probe_corpus_deep_mixed_nesting_before_the_model_is_skipped() {
    let body = deeply_nested(br#"[{"a":"#, b"}]", br#","stream":false}"#);
    assert_eq!(fields(&body), (None, Some(false)));
}

#[test]
fn probe_corpus_deep_nesting_that_never_closes_is_an_error_not_a_crash() {
    let mut body = br#"{"messages":"#.to_vec();
    body.extend(std::iter::repeat_n(b'[', DEEP));
    assert_rejected(&body);
}

// ---------------------------------------------------------------- corpus: surrogates

#[test]
fn probe_corpus_a_lone_surrogate_escape_in_a_skipped_field_is_accepted() {
    // Escapes in skipped values are checked for syntax only (6.7); RFC 8259 tolerates them.
    for escape in [
        r"\ud800",
        r"\udbff",
        r"\udc00",
        r"\udfff",
        r"\ud800\u0041",
        r"\ud800x",
    ] {
        let body = format!(r#"{{"x":"{escape}","model":"m"}}"#);
        assert_eq!(
            fields(body.as_bytes()),
            (Some("m".to_owned()), None),
            "{escape}"
        );
    }
}

#[test]
fn probe_corpus_a_lone_surrogate_escape_in_the_model_is_an_error() {
    // The model is decoded into a Rust string, which cannot hold a lone surrogate, and the
    // engine could not name the model either.
    for escape in [r"\ud800", r"\udc00", r"\ud800\u0041"] {
        assert_rejected(format!(r#"{{"model":"{escape}"}}"#).as_bytes());
    }
}

// ---------------------------------------------------------------- property tests

/// A JSON value of bounded depth (at most 4), far below the 128 of `serde_json::Value`.
fn arbitrary_value() -> impl Strategy<Value = Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::Bool),
        any::<i64>().prop_map(|n| Value::Number(n.into())),
        any::<f64>().prop_filter_map("finite", |f| serde_json::Number::from_f64(f)
            .map(Value::Number)),
        any::<String>().prop_map(Value::String),
    ];
    leaf.prop_recursive(4, 24, 4, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..4).prop_map(Value::Array),
            // Nested keys include the ones the probe reads: they must be skipped there.
            prop::collection::vec(
                (
                    prop_oneof![
                        "[a-z]{0,4}",
                        Just("model".to_owned()),
                        Just("stream".to_owned())
                    ],
                    inner
                ),
                0..4
            )
            .prop_map(|pairs| Value::Object(pairs.into_iter().collect())),
        ]
    })
}

/// A value for `model`: valid (string, null) or wrong-typed.
fn model_value() -> impl Strategy<Value = Value> {
    prop_oneof![
        4 => any::<String>().prop_map(Value::String),
        1 => Just(Value::Null),
        1 => arbitrary_value().prop_filter("not a string, not null", |v| !v.is_string() && !v.is_null()),
    ]
}

/// A value for `stream`: valid (bool, null) or wrong-typed.
fn stream_value() -> impl Strategy<Value = Value> {
    prop_oneof![
        4 => any::<bool>().prop_map(Value::Bool),
        1 => Just(Value::Null),
        1 => arbitrary_value().prop_filter("not a bool, not null", |v| !v.is_boolean() && !v.is_null()),
    ]
}

/// Extra fields under keys that cannot be `model` or `stream` (and are unique).
fn extra_fields() -> impl Strategy<Value = Vec<(String, Value)>> {
    prop::collection::vec(arbitrary_value(), 0..5).prop_map(|values| {
        values
            .into_iter()
            .enumerate()
            .map(|(i, v)| (format!("extra{i}"), v))
            .collect()
    })
}

/// The entries of one object: every key at most once, in any order.
fn object_entries() -> impl Strategy<Value = Vec<(String, Value)>> {
    (
        prop::option::of(model_value()),
        prop::option::of(stream_value()),
        extra_fields(),
    )
        .prop_flat_map(|(model, stream, mut entries)| {
            entries.extend(model.map(|v| ("model".to_owned(), v)));
            entries.extend(stream.map(|v| ("stream".to_owned(), v)));
            Just(entries).prop_shuffle()
        })
}

/// Entries in which `model` or `stream` appears twice, each time as a value or `null`, anywhere.
fn duplicated_entries() -> impl Strategy<Value = Vec<(String, Value)>> {
    let twice = prop_oneof![
        (model_or_null(), model_or_null()).prop_map(|(a, b)| ("model", a, b)),
        (stream_or_null(), stream_or_null()).prop_map(|(a, b)| ("stream", a, b)),
    ];
    (twice, extra_fields()).prop_flat_map(|((key, first, second), mut entries)| {
        entries.push((key.to_owned(), first));
        entries.push((key.to_owned(), second));
        Just(entries).prop_shuffle()
    })
}

fn model_or_null() -> impl Strategy<Value = Value> {
    prop_oneof![any::<String>().prop_map(Value::String), Just(Value::Null)]
}

fn stream_or_null() -> impl Strategy<Value = Value> {
    prop_oneof![any::<bool>().prop_map(Value::Bool), Just(Value::Null)]
}

fn render_compact(entries: &[(String, Value)]) -> String {
    let members: Vec<String> = entries
        .iter()
        .map(|(key, value)| {
            let key = serde_json::to_string(key).expect("a string always serialises");
            format!("{key}:{value}")
        })
        .collect();
    format!("{{{}}}", members.join(","))
}

/// What `probe` must return for a top-level object, computed on `serde_json::Value`.
///
/// This oracle is only valid where `Value` and the probe cannot differ on purpose, so the
/// generators above stay clear of the four documented exceptions:
/// - nesting deeper than 128 (`Value` hits its recursion limit, the probe is iterative; covered by
///   the `deep` corpus tests);
/// - duplicate keys (`Value` keeps the last one, the probe rejects; covered by
///   `a_duplicate_key_is_always_an_error`);
/// - lone surrogate escapes (`Value` rejects them everywhere, the probe only in a read field;
///   covered by the surrogate corpus tests; Rust strings cannot hold one, so none is generated);
/// - numbers outside the range of `f64` (`Value` rejects them, the probe checks their grammar only
///   and skips them like any other value; covered by
///   `probe_corpus_a_number_outside_the_f64_range_is_skipped_like_any_other_value`; the one
///   property that can write such a number asks [`value_hit_number_range`] first).
fn oracle(body: &str) -> Result<(Option<String>, Option<bool>), Error> {
    let Ok(Value::Object(map)) = serde_json::from_str::<Value>(body) else {
        return Err(Error);
    };
    let model = match map.get("model") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => return Err(Error),
    };
    let stream = match map.get("stream") {
        None | Some(Value::Null) => None,
        Some(Value::Bool(b)) => Some(*b),
        Some(_) => return Err(Error),
    };
    Ok((model, stream))
}

/// Whether `Value` refuses `body` at a number that no `f64` can hold, which is where the oracle
/// is blind: it stops there, whatever follows.
fn value_hit_number_range(body: &str) -> bool {
    serde_json::from_str::<Value>(body)
        .is_err_and(|error| error.to_string().starts_with("number out of range"))
}

fn probed_fields(body: &str) -> Result<(Option<String>, Option<bool>), Error> {
    probe(body.as_bytes()).map(|p| (p.model.map(Cow::into_owned), p.stream))
}

/// Renders `value` with `ws()` between every pair of tokens.
fn render_spaced(value: &Value, ws: &mut impl FnMut() -> String, out: &mut String) {
    match value {
        Value::Array(items) => {
            out.push('[');
            out.push_str(&ws());
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                    out.push_str(&ws());
                }
                render_spaced(item, ws, out);
                out.push_str(&ws());
            }
            out.push(']');
        }
        Value::Object(map) => {
            out.push('{');
            out.push_str(&ws());
            for (i, (key, item)) in map.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                    out.push_str(&ws());
                }
                out.push_str(&serde_json::to_string(key).expect("a string always serialises"));
                out.push_str(&ws());
                out.push(':');
                out.push_str(&ws());
                render_spaced(item, ws, out);
                out.push_str(&ws());
            }
            out.push('}');
        }
        scalar => out.push_str(&scalar.to_string()),
    }
}

fn whitespace_run() -> impl Strategy<Value = String> {
    prop::collection::vec(prop::sample::select(vec![' ', '\t', '\n', '\r']), 0..4)
        .prop_map(|chars| chars.into_iter().collect())
}

/// A byte to put into a valid body: mostly the structural ones that break or re-shape JSON,
/// sometimes any byte, so that invalid UTF-8 is reached too.
fn mutation_byte() -> impl Strategy<Value = u8> {
    prop_oneof![
        3 => prop::sample::select(b"{}[],:\"\\ -0.eEtfn\x00\n".to_vec()),
        1 => any::<u8>(),
    ]
}

/// A valid body with exactly one byte replaced, inserted or removed.
///
/// Unlike random bytes this stays one edit away from an object the probe accepts, so a good part
/// of the bodies are still accepted and the rest are refused for a reason the oracle also sees.
fn mutated_valid_body() -> impl Strategy<Value = Vec<u8>> {
    (
        object_entries(),
        0_u8..3,
        any::<prop::sample::Index>(),
        mutation_byte(),
    )
        .prop_map(|(entries, edit, at, byte)| {
            let mut bytes = render_compact(&entries).into_bytes();
            match edit {
                0 => {
                    let idx = at.index(bytes.len());
                    bytes[idx] = byte;
                }
                1 => bytes.insert(at.index(bytes.len() + 1), byte),
                _ => {
                    bytes.remove(at.index(bytes.len()));
                }
            }
            bytes
        })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn probe_agrees_with_value_oracle(entries in object_entries()) {
        let body = render_compact(&entries);
        prop_assert_eq!(probed_fields(&body), oracle(&body), "{}", body);
    }

    #[test]
    fn probe_agrees_with_value_oracle_for_arbitrary_bytes(bytes in prop::collection::vec(any::<u8>(), 0..64)) {
        // Mostly garbage: both must refuse it, and neither may panic.
        let expected = std::str::from_utf8(&bytes)
            .map_err(|_invalid| Error)
            .and_then(oracle);
        prop_assert_eq!(
            probe(&bytes).map(|p| (p.model.map(Cow::into_owned), p.stream)),
            expected,
            "{:?}", bytes
        );
    }

    #[test]
    fn probe_agrees_with_value_oracle_for_a_valid_body_with_one_byte_changed(
        bytes in mutated_valid_body()
    ) {
        let probed = probe(&bytes).map(|p| (p.model.map(Cow::into_owned), p.stream));
        let text = std::str::from_utf8(&bytes);
        // One edit can write a number such as `3E631`, where the oracle cannot judge.
        if text.is_ok_and(value_hit_number_range) {
            return Ok(());
        }
        let expected = text.map_err(|_invalid| Error).and_then(oracle);
        prop_assert_eq!(probed, expected, "{:?}", String::from_utf8_lossy(&bytes));
    }

    #[test]
    fn every_strict_prefix_of_a_valid_body_is_an_error(entries in object_entries()) {
        // Compact and without trailing whitespace: the closing brace is the last byte, so a
        // strict prefix is a truncated document (a prefix may also cut a UTF-8 sequence).
        let valid = render_compact(&entries);
        prop_assume!(oracle(&valid).is_ok());
        let bytes = valid.as_bytes();
        prop_assert!(probe(bytes).is_ok());
        for end in 0..bytes.len() {
            prop_assert!(
                probe(&bytes[..end]).is_err(),
                "prefix of {end} bytes of {valid} was accepted"
            );
        }
    }

    #[test]
    fn whitespace_between_tokens_never_changes_the_result(
        entries in object_entries(),
        runs in prop::collection::vec(whitespace_run(), 1..32),
        lead in whitespace_run(),
        trail in whitespace_run(),
    ) {
        let compact = render_compact(&entries);
        let value: Value = serde_json::from_str(&compact).expect("the generator renders valid JSON");

        let mut next = 0_usize;
        let mut ws = || {
            let run = runs[next % runs.len()].clone();
            next += 1;
            run
        };
        let mut spaced = String::new();
        render_spaced(&value, &mut ws, &mut spaced);
        let spaced = format!("{lead}{spaced}{trail}");

        prop_assert_eq!(probed_fields(&spaced), probed_fields(&compact), "{}", spaced);
    }

    #[test]
    fn a_duplicate_key_is_always_an_error(entries in duplicated_entries()) {
        let body = render_compact(&entries);
        prop_assert!(probe(body.as_bytes()).is_err(), "{body}");
    }
}
