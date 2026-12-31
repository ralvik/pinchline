//! An upstream that answers while the request body is still being written.

use std::sync::Arc;

use crate::common::{
    CloseHow, CloseKind, IO_TIMEOUT, Mock, ProxyHandle, Step, TestResult, client_sending,
    error_body, eventually, exchange, in_flight_drained,
};
use crate::{BIG_BODY, MAX_BODY, SMALL_RECV, big_request, early_413_body, proxy_for};
use pinchline::metrics::Outcome;
use pinchline::reply;
use tokio::sync::Notify;
use tokio::time::timeout;

// A 413 sent while the proxy's body write is blocked is relayed whole, not a 502.
#[tokio::test]
async fn early_413_during_body_write_is_relayed_not_502() -> TestResult {
    let reject = early_413_body();
    // The mock reads nothing and answers at once, so the proxy's write of 8 MiB stalls.
    let mut steps = vec![Step::NeverRead];
    steps.extend(Step::response(
        413,
        &[("content-type", "application/json")],
        &reject,
    ));
    let mock = Mock::builder()
        .recv_buffer(SMALL_RECV)
        .start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;

    let (head, body) = exchange(&proxy, &big_request()).await?;

    assert_eq!(
        head.status, 413,
        "the upstream answer must not become a 502"
    );
    assert_eq!(body, reject);
    let window = mock.accepted_recv_buffer(0)?;
    assert!(
        window < BIG_BODY / 16,
        "the mock's receive buffer ({window} bytes) must be far below the body, or the write never blocks"
    );
    Ok(())
}

// After an early 413 the response arrives whole and the upstream is closed with FIN.
#[tokio::test]
async fn early_413_is_relayed_and_closes_with_fin() -> TestResult {
    let reject = early_413_body();
    // Only the head is read before answering; the monitor then drains whatever follows.
    let mut steps = vec![Step::ReadHead];
    steps.extend(Step::response(
        413,
        &[("content-type", "application/json")],
        &reject,
    ));
    let mock = Mock::builder()
        .recv_buffer(SMALL_RECV)
        .start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;

    let (head, body) = exchange(&proxy, &big_request()).await?;
    assert_eq!(head.status, 413);
    assert_eq!(body, reject);

    mock.wait_closed(0, IO_TIMEOUT).await?;
    in_flight_drained(&proxy).await?;
    assert_eq!(
        mock.close_kind(0).await,
        CloseKind::Fin,
        "a complete early response must close the upstream without a reset"
    );
    Ok(())
}

/// The whole `413` (head and body) as one buffer, so the mock sends it in a single write.
fn early_413_wire(reject: &[u8]) -> Vec<u8> {
    let mut wire = format!(
        "HTTP/1.1 413 Payload Too Large\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n",
        reject.len()
    )
    .into_bytes();
    wire.extend_from_slice(reject);
    wire
}

// A response hyper has already read is relayed whole even if the upstream resets afterwards. The
// mock resets only once the client holds the 413 head, so the response is certainly read before the
// failure: this guards the promise that holds, not the race of a response that arrives together
// with the reset (see the next test).
#[tokio::test]
async fn early_413_survives_upstream_reset() -> TestResult {
    let reject = early_413_body();
    let release = Arc::new(Notify::new());
    // NeverRead keeps the proxy's write of 8 MiB blocked while the 413 and, later, the reset
    // arrive.
    let steps = vec![
        Step::NeverRead,
        Step::Raw(early_413_wire(&reject)),
        Step::WaitFor(Arc::clone(&release)),
        Step::Close(CloseHow::Reset),
    ];
    let mock = Mock::builder()
        .recv_buffer(SMALL_RECV)
        .start(move |_| steps.clone());
    let proxy = proxy_for(&mock, MAX_BODY).await;

    let mut client = client_sending(&proxy, &big_request()).await?;
    let head = client.read_head().await?;
    // The head is at the client, so hyper had read the whole response: now the reset may come.
    release.notify_one();
    let body = client.read_body_content_length(&head).await?;

    assert_eq!(
        head.status, 413,
        "a reset after the response was read must not become a 502"
    );
    assert_eq!(body, reject, "a body already read in full must survive");
    mock.wait_closed(0, IO_TIMEOUT).await?;
    in_flight_drained(&proxy).await?;
    Ok(())
}

/// How one request of the race below ended, as the client saw it.
#[derive(Clone, Copy, Debug)]
enum Race {
    /// `413` with its whole body.
    Complete413,
    /// `413` head, then a body cut short (a prefix of the real one).
    Truncated413,
    /// `502 upstream_error`.
    UpstreamError502,
}

/// One request against the racing mock. Anything but the three allowed endings is an error.
async fn race_once(proxy: &ProxyHandle, reject: &[u8]) -> TestResult<Race> {
    let mut client = client_sending(proxy, &big_request()).await?;
    let head = client.read_head().await?;
    let len: usize = head
        .header("content-length")
        .ok_or("the response has no content-length")?
        .parse()?;
    let mut body = Vec::new();
    while body.len() < len {
        match client.read_some(len - body.len()).await {
            Ok(part) if !part.is_empty() => body.extend_from_slice(&part),
            // End of file or a reset: keep what arrived before it. A timeout is a hang.
            Err(error) if error.kind() == std::io::ErrorKind::TimedOut => {
                return Err("the client hung instead of ending the response".into());
            }
            Ok(_) | Err(_) => break,
        }
    }
    let complete = body.len() == len;
    match head.status {
        413 if complete => {
            if body != reject {
                return Err("a complete 413 body must be the engine's".into());
            }
            Ok(Race::Complete413)
        }
        413 => {
            if !reject.starts_with(&body) {
                return Err("a cut 413 body must be a prefix of the engine's".into());
            }
            Ok(Race::Truncated413)
        }
        502 if complete => {
            if body != error_body(reply::Error::UpstreamError) {
                return Err("a 502 must carry the upstream_error body".into());
            }
            Ok(Race::UpstreamError502)
        }
        status => Err(format!(
            "unexpected ending: status {status}, {} of {len} body bytes",
            body.len()
        )
        .into()),
    }
}

// When the reset races the response the client gets the 413 (whole or cut after its head) or 502
// upstream_error; nothing hangs and the request is released. The split between the endings is not
// asserted: it is printed for `--nocapture`.
#[tokio::test]
async fn early_413_racing_a_reset_ends_in_413_or_502() -> TestResult {
    const RUNS: usize = 20;
    let reject = early_413_body();
    // One write with the whole response, then the reset at once; nobody waits for the proxy.
    let steps = vec![
        Step::NeverRead,
        Step::Raw(early_413_wire(&reject)),
        Step::Close(CloseHow::Reset),
    ];
    let mock = Mock::builder()
        .recv_buffer(SMALL_RECV)
        .start(move |_| steps.clone());
    let mut proxy = proxy_for(&mock, MAX_BODY).await;

    let (mut complete, mut truncated, mut upstream_error) = (0_usize, 0_usize, 0_usize);
    let mut failure = None;
    for run in 0..RUNS {
        let ended = match timeout(IO_TIMEOUT, race_once(&proxy, &reject)).await {
            Ok(ended) => ended,
            Err(_elapsed) => Err("the request hung".into()),
        };
        match ended {
            Ok(Race::Complete413) => complete += 1,
            Ok(Race::Truncated413) => truncated += 1,
            Ok(Race::UpstreamError502) => upstream_error += 1,
            Err(err) => {
                failure = Some(format!("run {run}: {err}"));
                break;
            }
        }
        if let Err(err) = mock.wait_closed(run, IO_TIMEOUT).await {
            failure = Some(format!(
                "run {run}: the upstream connection stayed open: {err}"
            ));
            break;
        }
    }
    println!(
        "early_413_racing_a_reset: 413_complete={complete} 413_truncated={truncated} 502_upstream_error={upstream_error} of {RUNS} (os={})",
        std::env::consts::OS
    );
    if let Some(message) = failure {
        return Err(message.into());
    }

    assert_eq!(
        mock.connections().len(),
        RUNS,
        "one upstream connection per request"
    );
    in_flight_drained(&proxy).await?;
    eventually("the proxy answered every request", || {
        let answered: u64 = Outcome::ALL
            .iter()
            .map(|outcome| proxy.pools().requests(*outcome))
            .sum();
        answered == RUNS as u64
    })
    .await?;
    // A panic in the proxy ends the serving task, which `shutdown` reports.
    proxy.shutdown().await?;
    Ok(())
}

// ---------------------------------------------------------------------------------------
// Linux: reliable early 413 relay with write-error deferral
// ---------------------------------------------------------------------------------------

// On Linux, deferring peer-closed write errors in `UpstreamIo` lets hyper drain the write queue and
// read an early 413 from the kernel receive queue even when the upstream resets immediately with
// ~8 MiB still unread.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn early_413_relayed_reliably_on_linux_with_write_error_deferral() -> TestResult {
    const RUNS: usize = 20;
    let reject = early_413_body();
    // `Step::ReadHead` ensures hyper has exited `Writing::Init` before the early 413 + reset,
    // while `Step::NeverRead` leaves almost all of `BIG_BODY` unread at the reset.
    let steps = vec![
        Step::ReadHead,
        Step::NeverRead,
        Step::Raw(early_413_wire(&reject)),
        Step::Close(CloseHow::Reset),
    ];
    let mock = Mock::builder()
        .recv_buffer(SMALL_RECV)
        .start(move |_| steps.clone());
    let mut proxy = proxy_for(&mock, MAX_BODY).await;
    let request = big_request();

    for run in 0..RUNS {
        let (head, body) = exchange(&proxy, &request).await?;
        assert_eq!(
            head.status, 413,
            "run {run}: early 413 must not be lost as 502 on Linux"
        );
        assert_eq!(body, reject, "run {run}: early 413 body must match");
        mock.wait_closed(run, IO_TIMEOUT).await?;
    }

    assert_eq!(mock.connections().len(), RUNS);
    in_flight_drained(&proxy).await?;
    let budget = proxy.budget();
    eventually("the body budget returns to zero", || budget.used() == 0).await?;
    let expected_runs = u64::try_from(RUNS)?;
    eventually("every early 413 is counted completed", || {
        proxy.pools().requests(Outcome::Completed) == expected_runs
    })
    .await?;
    assert_eq!(
        proxy.pools().requests(Outcome::UpstreamError),
        0,
        "zero 502 losses expected on Linux"
    );
    proxy.shutdown().await?;
    Ok(())
}
