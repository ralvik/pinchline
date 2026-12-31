// The path rules and the allowlist are pure functions of a string, tested here because they are
// private to the crate. The query is not part of their input: the caller passes `Uri::path()`.

use http::Uri;
use proptest::prelude::*;

use crate::proxy::{allowed, check_path};
use crate::reply;

fn prefixes(list: &[&str]) -> Vec<String> {
    list.iter().map(|prefix| (*prefix).to_owned()).collect()
}

#[test]
fn check_path_accepts_clean_paths() {
    for path in [
        "/",
        "/v1",
        "/v1/",
        "/v1/models",
        "/v1/chat/completions",
        "/v1/chat/completions/",
        "/health",
        // A dot inside a name is not a dot segment.
        "/v1/a.b",
        "/v1/.hidden",
        "/v1/..x",
        "/v1/x..",
        "/v1/...",
        "/v1/a.b.c/d",
        "/v1/models/gpt-4_o.mini",
        // Percent escapes that do not hide a separator, a dot or a NUL.
        "/v1/%41",
        "/v1/a%20b",
        "/v1/%7Efoo",
        "/v1/models/org%3Amodel",
        // Not in the forbidden list: `?` and `#` are not part of a path, `%3f` is plain data.
        "/v1/a%3Fb",
    ] {
        assert_eq!(check_path(path), Ok(()), "{path} must be accepted");
    }
}

#[test]
fn check_path_rejects_dot_segments() {
    for path in [
        "/.",
        "/..",
        "/./",
        "/../",
        "/v1/.",
        "/v1/..",
        "/v1/./models",
        "/v1/../models",
        "/v1/models/.",
        "/v1/models/..",
        "/v1/models/./",
        "/v1/models/../",
        "/./v1",
        "/../v1",
        "/v1/a/./b/../c",
        "/v1/../../etc/passwd",
    ] {
        assert_eq!(
            check_path(path),
            Err(reply::Error::InvalidPath),
            "{path} has a dot segment"
        );
    }
}

#[test]
fn check_path_rejects_empty_segments_anywhere() {
    for path in [
        "//",
        "///",
        "//v1",
        "//v1/models",
        "/v1//models",
        "/v1//",
        "/v1/models//",
        "/v1/a//b/c",
        "/v1/a/b//",
    ] {
        assert_eq!(
            check_path(path),
            Err(reply::Error::InvalidPath),
            "{path} has an empty segment"
        );
    }
}

#[test]
fn check_path_rejects_a_backslash_anywhere() {
    for path in [
        "/v1\\models",
        "/\\",
        "/\\v1",
        "/v1/models\\",
        "/v1/a\\..\\b",
        "/v1/\\\\",
    ] {
        assert_eq!(
            check_path(path),
            Err(reply::Error::InvalidPath),
            "{path} has a backslash"
        );
    }
}

#[test]
fn check_path_rejects_encoded_dots_slashes_backslashes_and_nul_in_any_case() {
    for path in [
        "/v1/%2e",
        "/v1/%2E",
        "/v1/%2e%2e",
        "/v1/%2E%2E",
        "/v1/%2e./x",
        "/v1/.%2e/x",
        "/v1/a%2eb",
        "/v1/a%2Eb",
        "/v1/%2f",
        "/v1/%2F",
        "/v1%2fmodels",
        "/v1%2Fmodels",
        "/v1/a%2fb",
        "/v1/a%2Fb",
        "/v1/%5c",
        "/v1/%5C",
        "/v1/a%5cb",
        "/v1/a%5Cb",
        "/v1/%00",
        "/v1/a%00b",
        "/v1/models%00",
        "/%2e%2e/etc",
        "/%2f",
        "/%00",
        "/v1/models/%2e%2e%2f%2e%2e%2fsecret",
    ] {
        assert_eq!(
            check_path(path),
            Err(reply::Error::InvalidPath),
            "{path} has a forbidden percent-encoded form"
        );
    }
}

#[test]
fn check_path_accepts_other_percent_escapes() {
    // A different decoding downstream can only hide a separator, a dot or a NUL; every other
    // escape is ordinary data and must reach the engine untouched.
    for path in [
        "/v1/%41",
        "/v1/%20",
        "/v1/%41%42%43",
        "/v1/%e4%b8%ad",
        "/v1/%7e",
    ] {
        assert_eq!(check_path(path), Ok(()), "{path} must be accepted");
    }
}

#[test]
fn check_path_does_not_inspect_the_query_because_it_is_not_given_one() {
    // The proxy hands over `Uri::path()`: whatever follows `?` never reaches the rules.
    let uri: Uri = "/v1/models?next=%2e%2e%2f%2f..%5c%00&x=//"
        .parse()
        .expect("a path with a query is a valid origin-form target");

    assert_eq!(uri.path(), "/v1/models");
    assert_eq!(check_path(uri.path()), Ok(()));
}

#[test]
fn allowed_prefix_without_trailing_slash_matches_at_a_segment_boundary() {
    let list = prefixes(&["/v1"]);
    for path in ["/v1", "/v1/", "/v1/models", "/v1/chat/completions"] {
        assert!(allowed(path, &list), "/v1 must allow {path}");
    }
    for path in [
        "/v1beta",
        "/v1beta/models",
        "/v10",
        "/v1.",
        "/v1-x",
        "/v",
        "/",
        "/v2",
    ] {
        assert!(!allowed(path, &list), "/v1 must not allow {path}");
    }
}

#[test]
fn allowed_prefix_with_trailing_slash_requires_the_slash() {
    let list = prefixes(&["/v1/"]);
    for path in ["/v1/", "/v1/models", "/v1/a/b"] {
        assert!(allowed(path, &list), "/v1/ must allow {path}");
    }
    for path in ["/v1", "/v1beta", "/v1beta/models", "/v2/", "/"] {
        assert!(!allowed(path, &list), "/v1/ must not allow {path}");
    }
}

#[test]
fn allowed_root_prefix_matches_every_path() {
    let list = prefixes(&["/"]);
    for path in ["/", "/v1", "/v1/models", "/anything/at/all", "/x.y"] {
        assert!(allowed(path, &list), "/ must allow {path}");
    }
}

#[test]
fn allowed_with_several_prefixes_matches_any_of_them() {
    let list = prefixes(&["/v1", "/health", "/metrics/"]);
    for path in ["/v1/models", "/v1", "/health", "/health/live", "/metrics/x"] {
        assert!(allowed(path, &list), "{path} must be allowed");
    }
    for path in ["/healthz", "/metrics", "/v1beta", "/other", "/"] {
        assert!(!allowed(path, &list), "{path} must not be allowed");
    }
}

#[test]
fn allowed_with_no_prefix_matches_nothing() {
    assert!(!allowed("/", &[]));
    assert!(!allowed("/v1/models", &[]));
}

#[test]
fn allowed_is_case_sensitive_and_matches_the_raw_path() {
    let list = prefixes(&["/v1"]);
    assert!(!allowed("/V1/models", &list));
    assert!(
        !allowed("/%76%31/models", &list),
        "a percent-encoded spelling is not the prefix"
    );
}

/// The reference for `allowed`, in plain words: the path equals the prefix, or continues it at a
/// segment boundary (the prefix ends with `/`, or the next character of the path is `/`).
fn reference_allowed(path: &str, prefixes: &[String]) -> bool {
    prefixes.iter().any(|prefix| {
        path == prefix
            || path
                .strip_prefix(prefix.as_str())
                .is_some_and(|rest| prefix.ends_with('/') || rest.starts_with('/'))
    })
}

fn clean_segment() -> impl Strategy<Value = String> {
    "[a-z0-9_.-]{1,8}".prop_filter("not a dot segment", |segment| {
        segment != "." && segment != ".."
    })
}

fn clean_path() -> impl Strategy<Value = String> {
    (prop::collection::vec(clean_segment(), 1..6), any::<bool>()).prop_map(
        |(segments, trailing)| {
            format!("/{}{}", segments.join("/"), if trailing { "/" } else { "" })
        },
    )
}

/// Where a forbidden form goes in a path built from `segments`.
#[derive(Debug, Clone)]
enum Forbidden {
    DotSegment { at: usize, double: bool },
    EmptySegment { at: usize },
    Insert { at: usize, text: &'static str },
}

fn forbidden() -> impl Strategy<Value = Forbidden> {
    prop_oneof![
        (any::<usize>(), any::<bool>())
            .prop_map(|(at, double)| Forbidden::DotSegment { at, double }),
        any::<usize>().prop_map(|at| Forbidden::EmptySegment { at }),
        (
            any::<usize>(),
            prop::sample::select(vec!["\\", "%2e", "%2E", "%2f", "%2F", "%5c", "%5C", "%00",])
        )
            .prop_map(|(at, text)| Forbidden::Insert { at, text }),
    ]
}

fn spoil(segments: &[String], how: &Forbidden) -> String {
    match how {
        Forbidden::DotSegment { at, double } => {
            let mut segments = segments.to_vec();
            let at = at % segments.len();
            segments[at] = if *double { ".." } else { "." }.to_owned();
            format!("/{}", segments.join("/"))
        }
        Forbidden::EmptySegment { at } => {
            // Before an existing segment, so the empty one is followed by a `/`: `//`.
            let mut segments = segments.to_vec();
            segments.insert(at % segments.len(), String::new());
            format!("/{}", segments.join("/"))
        }
        Forbidden::Insert { at, text } => {
            let mut path = format!("/{}", segments.join("/"));
            // The clean path is ASCII, so every index is a character boundary.
            path.insert_str(at % (path.len() + 1), text);
            path
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1024))]

    #[test]
    fn check_path_rejects_every_path_with_a_forbidden_form_inserted(
        segments in prop::collection::vec(clean_segment(), 1..6),
        how in forbidden(),
    ) {
        let path = spoil(&segments, &how);
        prop_assert_eq!(
            check_path(&path),
            Err(reply::Error::InvalidPath),
            "{} ({:?})", path, how
        );
    }

    #[test]
    fn check_path_accepts_every_path_of_clean_segments(path in clean_path()) {
        prop_assert_eq!(check_path(&path), Ok(()), "{}", path);
    }

    #[test]
    fn allowed_agrees_with_the_reference_model(
        path in "/[ab/]{0,10}",
        list in prop::collection::vec("/[ab/]{0,4}", 0..4),
    ) {
        prop_assert_eq!(
            allowed(&path, &list),
            reference_allowed(&path, &list),
            "path {:?} prefixes {:?}", path, list
        );
    }
}

/// Text made mostly of the pieces the path rules care about, mixed with arbitrary characters.
fn path_text() -> impl Strategy<Value = String> {
    let piece = prop_oneof![
        3 => prop::sample::select(vec!["/", ".", "..", "a", "v1"]).prop_map(str::to_owned),
        3 => prop::sample::select(vec![
            "%2e", "%2E", "%2f", "%2F", "%5c", "%5C", "%00", "%41",
        ])
        .prop_map(str::to_owned),
        2 => prop::sample::select(vec!["\\", "%", "%2", "%5", "%0", "e", "F", "c", "0"])
            .prop_map(str::to_owned),
        1 => any::<char>().prop_map(String::from),
    ];
    prop::collection::vec(piece, 0..10).prop_map(|pieces| pieces.concat())
}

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

// The default case count, so that `PROPTEST_CASES` can lengthen the run.
proptest! {
    #[test]
    fn path_rules_hold_for_arbitrary_text(
        path in prop_oneof![path_text(), any::<String>()],
        tail in path_text(),
    ) {
        let prefix = format!("/{tail}");
        let joined = format!("{prefix}{path}");

        for path in [&path, &joined] {
            let lower = path.to_ascii_lowercase();
            let dot_segment = path.split('/').any(|segment| segment == "." || segment == "..");
            if check_path(path).is_ok() {
                // Nothing is left for an engine to decode differently: decoding adds no
                // separator, dot, backslash or NUL.
                let decoded = percent_decoded(path);
                for special in [b'/', b'.', b'\\', 0] {
                    let pieces = |bytes: &[u8]| bytes.split(|&byte| byte == special).count();
                    prop_assert_eq!(pieces(&decoded), pieces(path.as_bytes()), "{:?}", path);
                }
                prop_assert!(!dot_segment && !path.contains("//"), "{path:?}");
                prop_assert!(!path.contains('\\'), "{path:?}");
            } else {
                // Only the listed forms are refused.
                let escape = ["%2e", "%2f", "%5c", "%00"].iter().any(|form| lower.contains(form));
                prop_assert!(
                    escape || dot_segment || path.contains("//") || path.contains('\\'),
                    "{path:?}"
                );
            }

            let list = [prefix.clone()];
            // A match is the prefix itself or lies below it, after one slash whether or not the
            // prefix already ends with it, and nothing else matches. What lies below a match
            // matches too.
            let below = format!("{}/", prefix.strip_suffix('/').unwrap_or(&prefix));
            let at_boundary = path == &prefix || path.starts_with(&below);
            prop_assert_eq!(allowed(path, &list), at_boundary, "{:?} under {:?}", path, prefix);
            if at_boundary {
                prop_assert!(allowed(&format!("{path}/x"), &list), "{path:?} under {prefix:?}");
            }
        }

        let list = [prefix.clone()];
        prop_assert!(allowed(&prefix, &list), "{prefix:?}");
        prop_assert!(allowed(&format!("{prefix}/x"), &list), "{prefix:?}");
        if !prefix.ends_with('/') {
            prop_assert!(!allowed(&format!("{prefix}x"), &list), "{prefix:?}");
        }
    }
}
