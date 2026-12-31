//! Cost of `probe::probe` by body size; the numbers set `PROBE_THRESHOLD`.

use divan::counter::BytesCount;
use divan::{Bencher, black_box};
use pinchline::probe::probe;

fn main() {
    divan::main();
}

const SIZES: [usize; 8] = [
    1 << 10,
    4 << 10,
    16 << 10,
    32 << 10,
    64 << 10,
    128 << 10,
    256 << 10,
    1 << 20,
];

const ASCII_TURN: &str = "{\"role\":\"user\",\"content\":\"Summarize the following incident report and list the three most likely root causes, with the evidence for each one.\"},";
const MIXED_TURN: &str = "{\"role\":\"user\",\"content\":\"Riassumi il rapporto: la città è «già» sommersa, 東京の天気は雨です, привет мир \\\"citazione\\\"\\n\\t\\u00e8 fine.\"},";

const MODEL: &str = "llama-3.1-70b-instruct";
/// The last message, which closes the array without a trailing comma.
const LAST_TURN: &str = "{\"role\":\"user\",\"content\":\"x\"}]";
const HEAD: &str = "{\"model\":\"llama-3.1-70b-instruct\",\"stream\":true,";
const TAIL: &str = ",\"stream\":true,\"model\":\"llama-3.1-70b-instruct\"}";

/// A chat body of about `size` bytes; `model_first` puts `model` and `stream` before `messages`,
/// otherwise they come after it.
fn body(size: usize, turn: &str, model_first: bool) -> Vec<u8> {
    let mut out = String::with_capacity(size + turn.len());
    if model_first {
        out.push_str(HEAD);
    } else {
        out.push('{');
    }
    out.push_str("\"messages\":[");
    while out.len() + turn.len() + LAST_TURN.len() + TAIL.len() < size {
        out.push_str(turn);
    }
    out.push_str(LAST_TURN);
    out.push_str(if model_first { "}" } else { TAIL });
    out.into_bytes()
}

fn run(bencher: Bencher<'_, '_>, size: usize, turn: &str, model_first: bool) {
    let bytes = body(size, turn, model_first);
    let len = bytes.len();
    // A body the probe rejects would time the early-reject path and set the threshold wrongly.
    let accepted = probe(&bytes).expect("the generated body must be accepted by the probe");
    assert_eq!(accepted.model.as_deref(), Some(MODEL));
    assert_eq!(accepted.stream, Some(true));
    bencher
        .counter(BytesCount::new(len))
        .bench_local(|| probe(black_box(&bytes)).is_ok());
}

#[divan::bench(args = SIZES)]
fn ascii_model_first(bencher: Bencher<'_, '_>, size: usize) {
    run(bencher, size, ASCII_TURN, true);
}

#[divan::bench(args = SIZES)]
fn mixed_model_first(bencher: Bencher<'_, '_>, size: usize) {
    run(bencher, size, MIXED_TURN, true);
}

#[divan::bench(args = SIZES)]
fn ascii_model_last(bencher: Bencher<'_, '_>, size: usize) {
    run(bencher, size, ASCII_TURN, false);
}

#[divan::bench(args = SIZES)]
fn mixed_model_last(bencher: Bencher<'_, '_>, size: usize) {
    run(bencher, size, MIXED_TURN, false);
}
