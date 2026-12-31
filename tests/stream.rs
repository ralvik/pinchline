//! Contract of the SSE three-state line tracker and stream errors.
//!
//! Covers hand-picked corpus edge cases and property-based checks against a byte-by-byte
//! reference oracle across arbitrary chunk splits.

use std::collections::HashSet;

use pinchline::stream::{ChunkKind, Error, LineState, LineTracker};
use proptest::prelude::*;

/// Pure byte-by-byte reference oracle for the line tracker.
///
/// Empty chunks always return [`ChunkKind::KeepAlive`] without changing `state`.
fn oracle_classify(state: &mut LineState, chunk: &[u8]) -> ChunkKind {
    if chunk.is_empty() {
        return ChunkKind::KeepAlive;
    }

    let entered = *state;
    let mut has_data = entered == LineState::InData;
    let mut first_eol_end = None;

    for (i, &byte) in chunk.iter().enumerate() {
        if byte == b'\r' || byte == b'\n' {
            if entered == LineState::InComment && first_eol_end.is_none() {
                let end = if byte == b'\r' && chunk.get(i + 1) == Some(&b'\n') {
                    i + 2
                } else {
                    i + 1
                };
                first_eol_end = Some(end);
            }
            *state = LineState::LineStart;
        } else if *state == LineState::LineStart {
            if byte == b':' {
                *state = LineState::InComment;
            } else {
                *state = LineState::InData;
                has_data = true;
            }
        }
    }

    if has_data {
        let trim_prefix = if entered == LineState::InComment {
            first_eol_end.expect("data after InComment must follow a line terminator")
        } else {
            0
        };
        ChunkKind::Data { trim_prefix }
    } else {
        ChunkKind::KeepAlive
    }
}

fn assert_sequence(steps: &[(&[u8], ChunkKind, LineState)]) {
    let mut tracker = LineTracker::new();
    for (index, &(chunk, expected_kind, expected_state)) in steps.iter().enumerate() {
        let kind = tracker.classify(chunk);
        assert_eq!(
            kind,
            expected_kind,
            "step {index} ({:?}): unexpected chunk kind",
            String::from_utf8_lossy(chunk)
        );
        assert_eq!(
            tracker.state(),
            expected_state,
            "step {index} ({:?}): unexpected line state",
            String::from_utf8_lossy(chunk)
        );
    }
}

#[test]
fn line_tracker_corpus_handles_comments_data_splits_and_crlf() {
    let initial = LineTracker::new();
    assert_eq!(initial.state(), LineState::LineStart);
    assert_eq!(LineTracker::default(), initial);

    let data0 = ChunkKind::Data { trim_prefix: 0 };
    let ka = ChunkKind::KeepAlive;

    // Ordinary data, whole keep-alive comments, blank lines, and coalesced ping + data.
    assert_sequence(&[
        (b"data: {\"id\":1}\n\n", data0, LineState::LineStart),
        (b": ping\n\n", ka, LineState::LineStart),
        (b":\r\n", ka, LineState::LineStart),
        (b"\n\n", ka, LineState::LineStart),
        (b"\r\n", ka, LineState::LineStart),
        (b"\r", ka, LineState::LineStart),
        (b":\n\ndata: {\"ok\":true}\n\n", data0, LineState::LineStart),
    ]);

    // Split comments, CRLF tail trimming, and `\r` split from `\n`.
    assert_sequence(&[
        (b":", ka, LineState::InComment),
        (b" ping\n\n", ka, LineState::LineStart),
    ]);
    assert_sequence(&[
        (b": pi", ka, LineState::InComment),
        (
            b"ng\r\ndata: 1\n\n",
            ChunkKind::Data { trim_prefix: 4 },
            LineState::LineStart,
        ),
    ]);
    assert_sequence(&[
        (b": pi", ka, LineState::InComment),
        (b"ng\r", ka, LineState::LineStart),
        (b"\ndata: 1\n\n", data0, LineState::LineStart),
    ]);
    assert_sequence(&[
        (b": pi", ka, LineState::InComment),
        (
            b"ng\r\n: second\ndata: 1\n\n",
            ChunkKind::Data { trim_prefix: 4 },
            LineState::LineStart,
        ),
    ]);
    assert_sequence(&[
        (b": pi", ka, LineState::InComment),
        (
            b"ng\r\rdata: 1\n",
            ChunkKind::Data { trim_prefix: 3 },
            LineState::LineStart,
        ),
    ]);
    assert_sequence(&[
        (b": ping", ka, LineState::InComment),
        (b"data: still-comment", ka, LineState::InComment),
        (b"\n", ka, LineState::LineStart),
    ]);

    // A data line continued by `:` without a newline stays `InData` and is never a comment.
    assert_sequence(&[
        (b"data: a", data0, LineState::InData),
        (b":b", data0, LineState::InData),
        (b"c\n\n", data0, LineState::LineStart),
    ]);

    // Coalesced data + split comment, and terminating `\n` while `InData`.
    assert_sequence(&[
        (b"data: 1\n: pi", data0, LineState::InComment),
        (b"ng\n", ka, LineState::LineStart),
        (b"data: 2", data0, LineState::InData),
        (b"\n: ping\n", data0, LineState::LineStart),
    ]);

    // Empty chunk `b""` is always `KeepAlive` without changing state, in all three states.
    assert_sequence(&[
        (b"", ka, LineState::LineStart),
        (b": pi", ka, LineState::InComment),
        (b"", ka, LineState::InComment),
        (
            b"ng\ndata: a",
            ChunkKind::Data { trim_prefix: 3 },
            LineState::InData,
        ),
        (b"", ka, LineState::InData),
        (b"b\n", data0, LineState::LineStart),
    ]);
}

#[test]
fn stream_types_implement_copy_eq_and_hash() {
    let states = HashSet::from([
        LineState::LineStart,
        LineState::InComment,
        LineState::InData,
    ]);
    assert_eq!(states.len(), 3);

    let kinds = HashSet::from([
        ChunkKind::KeepAlive,
        ChunkKind::Data { trim_prefix: 0 },
        ChunkKind::Data { trim_prefix: 4 },
    ]);
    assert_eq!(kinds.len(), 3);

    let errors = HashSet::from([Error::Upstream, Error::Timeout, Error::Ejected]);
    assert_eq!(errors.len(), 3);
    assert_eq!(
        Error::Upstream.to_string(),
        "upstream failed before the response completed"
    );
    assert_eq!(
        Error::Timeout.to_string(),
        "upstream timed out before the response completed"
    );
    assert_eq!(
        Error::Ejected.to_string(),
        "upstream was ejected before the first data chunk"
    );
    let ejected = Error::Ejected;
    let copy = ejected;
    assert_eq!(ejected, copy, "`Error` is `Copy` and `Eq`");
}

// ---------------------------------------------------------------- property tests

#[derive(Clone, Debug)]
enum SseLine {
    Blank(&'static [u8]),
    Comment(Vec<u8>, &'static [u8]),
    Data(Vec<u8>, &'static [u8]),
}

#[derive(Clone, Debug)]
enum Tail {
    None,
    Comment(Vec<u8>),
    Data(Vec<u8>),
}

/// One line terminator recognised by SSE.
fn eol() -> impl Strategy<Value = &'static [u8]> {
    prop_oneof![
        Just(b"\n".as_slice()),
        Just(b"\r".as_slice()),
        Just(b"\r\n".as_slice()),
    ]
}

/// Line body without `\r` or `\n`, including `:`, JSON punctuation, and non-ASCII UTF-8.
fn line_fragment() -> impl Strategy<Value = Vec<u8>> {
    let piece = prop_oneof![
        3 => Just(b"data: {\"k\":\"v:1\"}".to_vec()),
        2 => Just(b":".to_vec()),
        2 => Just(b"ping".to_vec()),
        2 => Just("caf\u{e9}:\u{4e2d}\u{6587}\u{1f600}".as_bytes().to_vec()),
        2 => prop::collection::vec(
            prop::sample::select(b"abc: 012{}[]\"".to_vec()),
            1..6,
        ),
    ];
    prop::collection::vec(piece, 0..4).prop_map(|parts| parts.concat())
}

/// Leading bytes of a data line: non-empty and never starting with `:`, `\r`, or `\n`.
fn data_lead() -> impl Strategy<Value = Vec<u8>> {
    prop_oneof![
        4 => Just(b"data: ".to_vec()),
        2 => Just(b"event: ".to_vec()),
        1 => Just(b"id: ".to_vec()),
        1 => Just(b"d".to_vec()),
        1 => Just("\u{e9}".as_bytes().to_vec()),
    ]
}

/// A full SSE byte stream together with the byte offset where its first data line starts.
fn sse_stream() -> impl Strategy<Value = (Vec<u8>, Option<usize>)> {
    let line = prop_oneof![
        2 => eol().prop_map(SseLine::Blank),
        3 => (line_fragment(), eol()).prop_map(|(body, end)| SseLine::Comment(body, end)),
        3 => (data_lead(), line_fragment(), eol()).prop_map(|(mut lead, rest, end)| {
            lead.extend_from_slice(&rest);
            SseLine::Data(lead, end)
        }),
    ];
    let tail = prop_oneof![
        3 => Just(Tail::None),
        1 => line_fragment().prop_map(Tail::Comment),
        1 => (data_lead(), line_fragment()).prop_map(|(mut lead, rest)| {
            lead.extend_from_slice(&rest);
            Tail::Data(lead)
        }),
    ];
    (prop::collection::vec(line, 0..10), tail).prop_map(|(lines, tail)| {
        let mut full = Vec::new();
        let mut first_data = None;
        for line in lines {
            match line {
                SseLine::Blank(end) => full.extend_from_slice(end),
                SseLine::Comment(body, end) => {
                    full.push(b':');
                    full.extend_from_slice(&body);
                    full.extend_from_slice(end);
                }
                SseLine::Data(body, end) => {
                    if first_data.is_none() {
                        first_data = Some(full.len());
                    }
                    full.extend_from_slice(&body);
                    full.extend_from_slice(end);
                }
            }
        }
        match tail {
            Tail::None => {}
            Tail::Comment(body) => {
                full.push(b':');
                full.extend_from_slice(&body);
            }
            Tail::Data(body) => {
                if first_data.is_none() {
                    first_data = Some(full.len());
                }
                full.extend_from_slice(&body);
            }
        }
        (full, first_data)
    })
}

/// An SSE stream plus sorted split indices (allowing duplicates for 0-byte splits in any state).
fn sse_stream_and_splits() -> impl Strategy<Value = (Vec<u8>, Option<usize>, Vec<usize>)> {
    sse_stream().prop_flat_map(|(full, first_data)| {
        let len = full.len();
        let mut interesting = vec![0, len];
        for (i, &byte) in full.iter().enumerate() {
            if byte == b':' {
                interesting.push(i);
            }
            if byte == b'\r' && full.get(i + 1) == Some(&b'\n') {
                interesting.push(i + 1);
            }
        }
        let cut = prop_oneof![
            2 => 0..=len,
            1 => prop::sample::select(interesting),
        ];
        let cuts = prop::collection::vec(cut, 0..=20).prop_map(|mut cuts| {
            cuts.sort_unstable();
            cuts
        });
        (Just(full), Just(first_data), cuts)
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(4096))]

    #[test]
    fn proptest_line_tracker_matches_byte_oracle_under_arbitrary_splits(
        (full, first_data_start, cuts) in sse_stream_and_splits()
    ) {
        let mut tracker = LineTracker::new();
        let mut oracle_state = LineState::LineStart;

        let mut forwarded = Vec::new();
        let mut released = false;
        let mut prev = 0;

        for (idx, cut) in cuts.into_iter().chain(std::iter::once(full.len())).enumerate() {
            let chunk = &full[prev..cut];
            prev = cut;

            let actual = tracker.classify(chunk);
            let expected = oracle_classify(&mut oracle_state, chunk);
            prop_assert_eq!(actual, expected, "chunk {} ({:?})", idx, chunk);
            prop_assert_eq!(tracker.state(), oracle_state, "state after chunk {}", idx);

            if released {
                forwarded.extend_from_slice(chunk);
            } else if let ChunkKind::Data { trim_prefix } = actual {
                prop_assert!(
                    trim_prefix < chunk.len(),
                    "trim_prefix {trim_prefix} must be < chunk.len() {}",
                    chunk.len()
                );
                forwarded.extend_from_slice(&chunk[trim_prefix..]);
                released = true;
            }
        }

        // Final-state split invariance: arbitrary chunk boundaries never change the ending state.
        let mut unsplit = LineTracker::new();
        let _ = unsplit.classify(&full);
        prop_assert_eq!(tracker.state(), unsplit.state());

        // Hold-phase data preservation: no lost data bytes and no leaked comment tails.
        match first_data_start {
            None => {
                prop_assert!(!released, "comment-only stream must never release the hold");
                prop_assert!(forwarded.is_empty());
            }
            Some(data_start) => {
                prop_assert!(released, "stream containing data must release the hold");
                let expected_tail = &full[data_start..];
                prop_assert!(
                    forwarded.ends_with(expected_tail),
                    "data bytes were lost or corrupted"
                );
                let lead_len = forwarded.len() - expected_tail.len();
                let start = data_start - lead_len;
                prop_assert_eq!(&forwarded[..lead_len], &full[start..data_start]);
                prop_assert!(
                    start == 0 || full[start - 1] == b'\n' || full[start - 1] == b'\r',
                    "partial comment tail leaked before first data at byte {start}"
                );
            }
        }
    }
}
