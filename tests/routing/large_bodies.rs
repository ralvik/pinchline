//! Large bodies are routed and relayed like small ones.

use crate::common::{ConfigBuilder, TestResult, eventually};
use crate::{Fleet, MIB, json_post};
use pinchline::reply;

/// `{"model":<model>,"messages":"<padding>"}` of exactly `len` bytes, the model first.
fn model_first_body(model: &str, len: usize) -> Vec<u8> {
    let head = format!("{{\"model\":\"{model}\",\"messages\":\"");
    let tail = "\"}";
    let mut body = head.into_bytes();
    body.resize(len - tail.len(), b'x');
    body.extend_from_slice(tail.as_bytes());
    assert_eq!(body.len(), len);
    body
}

// The real path of a long body: chunks from the client, the asynchronous growth of the buffer
// (copies of several MiB), the request body, the mock. Not repetitive, so a copy that moves a
// piece to the wrong place shows.
#[tokio::test]
async fn a_body_of_several_mebibytes_reaches_the_mock_byte_for_byte() -> TestResult {
    const LEN: usize = 9 * MIB;
    let fleet = Fleet::start_with(
        true,
        ConfigBuilder::new()
            .max_body_bytes(16 * MIB as u64)
            .budget_bytes(64 * MIB as u64),
    )
    .await;
    let mut body = b"{\"model\":\"beta\",\"messages\":\"".to_vec();
    let mut state = 0x2545_f491_u32;
    while body.len() < LEN - 2 {
        state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        body.push(b'a' + u8::try_from((state >> 24) % 26)?);
    }
    body.extend_from_slice(b"\"}");
    assert_eq!(body.len(), LEN);

    fleet
        .assert_routed(&["application/json"], &body, "beta", "9 MiB")
        .await
}

// Bodies around and far above the size at which the probe moves to a blocking thread (at most
// 64 KiB) are routed like small ones, the model at the front or at the back. The 64 KiB steps
// follow `PROBE_THRESHOLD` in `src/proxy.rs`, which is private: change them together.
#[tokio::test]
async fn bodies_around_and_above_the_blocking_probe_threshold_are_routed() -> TestResult {
    let fleet = Fleet::start_with(true, ConfigBuilder::new().max_body_bytes(4 * MIB as u64)).await;
    let sizes = [
        1024,
        32 * 1024,
        64 * 1024 - 1,
        64 * 1024,
        64 * 1024 + 1,
        256 * 1024,
        MIB,
        2 * MIB,
    ];

    for size in sizes {
        let front = model_first_body("beta", size);
        fleet
            .assert_routed(
                &["application/json"],
                &front,
                "beta",
                &format!("{size} front"),
            )
            .await?;
        // The model after the padding: the whole body has to be scanned to find it.
        let back = format!(
            "{{\"messages\":\"{}\",\"model\":\"alpha\"}}",
            "y".repeat(size)
        )
        .into_bytes();
        fleet
            .assert_routed(
                &["application/json"],
                &back,
                "alpha",
                &format!("{size} back"),
            )
            .await?;
    }
    Ok(())
}

// A huge body that is not valid JSON is a `400` under a JSON media type, and a huge body that is
// valid but names no served model goes to the default pool.
#[tokio::test]
async fn huge_bodies_are_judged_like_small_ones() -> TestResult {
    let fleet = Fleet::start_with(true, ConfigBuilder::new().max_body_bytes(4 * MIB as u64)).await;

    let mut unterminated = model_first_body("beta", 2 * MIB);
    unterminated.truncate(2 * MIB - 2);
    fleet
        .assert_refused(
            &json_post(&unterminated),
            reply::Error::InvalidJson,
            "2 MiB, unterminated",
        )
        .await?;
    // A bad byte near the very end: the whole body must have been checked.
    let mut late_error = model_first_body("beta", 2 * MIB);
    let at = late_error.len() - 10;
    late_error[at] = 0xff;
    fleet
        .assert_refused(
            &json_post(&late_error),
            reply::Error::InvalidJson,
            "2 MiB, invalid UTF-8 at the end",
        )
        .await?;
    fleet
        .assert_routed(
            &["application/json"],
            &model_first_body("nobody", 2 * MIB),
            "rest",
            "2 MiB, unknown model",
        )
        .await
}

// A body as large as the whole budget can still be buffered, because growing reserves the increment
// and not a second copy of the buffer; the budget is empty afterwards.
#[tokio::test]
async fn a_body_as_large_as_the_whole_budget_is_buffered() -> TestResult {
    const WHOLE: usize = 256 * 1024;
    let fleet = Fleet::start_with(
        true,
        ConfigBuilder::new()
            .max_body_bytes(WHOLE as u64)
            .budget_bytes(WHOLE as u64),
    )
    .await;
    let budget = fleet.proxy.budget();
    assert_eq!(budget.limit().get(), WHOLE as u64, "precondition");

    // A body that fills the budget completely, on the path that probes and routes it.
    fleet
        .assert_routed(
            &["application/json"],
            &model_first_body("beta", WHOLE),
            "beta",
            "exactly the budget",
        )
        .await?;

    eventually("the budget is empty after the exchange", || {
        budget.used() == 0
    })
    .await?;
    // And again, to show nothing stayed charged.
    fleet
        .assert_routed(
            &["application/json"],
            &model_first_body("alpha", WHOLE),
            "alpha",
            "exactly the budget, again",
        )
        .await?;
    eventually("the budget is empty again", || budget.used() == 0).await
}
