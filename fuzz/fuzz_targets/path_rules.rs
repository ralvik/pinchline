//! The path rules and the allowlist against arbitrary text.
//!
//! The input is `tail`, a newline, `path`: the allowlist prefix is `/` followed by `tail`. Without
//! a newline the whole input is the path.

#![no_main]

use libfuzzer_sys::fuzz_target;
use pinchline::fuzzing::{allowed, check_path};
use pinchline::reply;

/// `path` percent-decoded once, as an engine reads it.
fn percent_decoded(path: &str) -> Vec<u8> {
    let hex = |byte: Option<&u8>| byte.and_then(|&byte| char::from(byte).to_digit(16));
    let bytes = path.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while let Some(&byte) = bytes.get(at) {
        let escaped = (byte == b'%')
            .then(|| Some(hex(bytes.get(at + 1))? * 16 + hex(bytes.get(at + 2))?))
            .flatten()
            .and_then(|value| u8::try_from(value).ok());
        decoded.push(escaped.unwrap_or(byte));
        at += if escaped.is_some() { 3 } else { 1 };
    }
    decoded
}

/// What is accepted gains nothing by decoding, and only the listed forms are refused.
fn check_hygiene(path: &str) {
    let lower = path.to_ascii_lowercase();
    let dot_segment = path
        .split('/')
        .any(|segment| segment == "." || segment == "..");
    match check_path(path) {
        Ok(()) => {
            let decoded = percent_decoded(path);
            for special in [b'/', b'.', b'\\', 0] {
                let pieces = |bytes: &[u8]| bytes.split(|&byte| byte == special).count();
                assert_eq!(pieces(&decoded), pieces(path.as_bytes()), "{path:?}");
            }
            assert!(!dot_segment && !path.contains("//"), "{path:?}");
            assert!(!path.contains('\\'), "{path:?}");
        }
        Err(error) => {
            assert_eq!(error, reply::Error::InvalidPath, "{path:?}");
            let escape = ["%2e", "%2f", "%5c", "%00"]
                .iter()
                .any(|form| lower.contains(form));
            assert!(
                escape || dot_segment || path.contains("//") || path.contains('\\'),
                "refused without a reason: {path:?}"
            );
        }
    }
}

/// A match is the prefix itself or continues it at a segment boundary, and nothing else matches.
fn check_allowlist(path: &str, prefix: &str) {
    let list = [prefix.to_owned()];
    let below = format!("{}/", prefix.strip_suffix('/').unwrap_or(prefix));
    let at_boundary = path == prefix || path.starts_with(&below);
    assert_eq!(
        allowed(path, &list),
        at_boundary,
        "{path:?} under {prefix:?}"
    );
    if at_boundary {
        assert!(
            allowed(&format!("{path}/x"), &list),
            "{path:?} under {prefix:?}"
        );
    }

    // Several prefixes allow what any one of them allows, and none allows nothing.
    let other = "/v1".to_owned();
    let both = [prefix.to_owned(), other.clone()];
    assert_eq!(
        allowed(path, &both),
        allowed(path, &list) || allowed(path, &[other]),
        "{path:?} under {both:?}"
    );
    assert!(!allowed(path, &[]), "{path:?} under no prefix");
}

fuzz_target!(|data: &[u8]| {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    let (tail, path) = text.split_once('\n').unwrap_or(("v1", text));
    let prefix = format!("/{tail}");
    // The joined path starts with the prefix, which arbitrary text rarely does.
    let joined = format!("{prefix}{path}");
    for path in [path, &joined] {
        check_hygiene(path);
        check_allowlist(path, &prefix);
    }

    let list = [prefix.clone()];
    assert!(allowed(&prefix, &list), "{prefix:?}");
    assert!(allowed(&format!("{prefix}/x"), &list), "{prefix:?}");
    if !prefix.ends_with('/') {
        assert!(!allowed(&format!("{prefix}x"), &list), "{prefix:?}");
    }
});
