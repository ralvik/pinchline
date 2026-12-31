//! Upstream dialing and bounded DNS lookups.

use std::hash::Hash;
use std::pin::{Pin, pin};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use pinchline::config::Upstream;
use pinchline::state::{LOOKUP_CAP, LookupLimit, LookupPermit};
use pinchline::upstream;
use tokio::net::TcpListener;
use tokio::time::timeout;

type TestResult = Result<(), Box<dyn std::error::Error>>;

/// Outer bound for I/O and permit waits: tells "never" from "late", nothing more.
const IO_TIMEOUT: Duration = Duration::from_secs(5);

fn assert_lookup_traits() {
    fn assert_limit<T: Clone + std::fmt::Debug + Send + Sync>() {}
    fn assert_permit<T: std::fmt::Debug + Send>() {}
    fn assert_error<T: Clone + Copy + std::fmt::Debug + PartialEq + Eq + Hash>() {}
    assert_limit::<LookupLimit>();
    assert_permit::<LookupPermit>();
    assert_error::<upstream::Error>();
    assert_error::<upstream::ConnectError>();
}

// The `Display` of a connect error is fixed text, one per variant, that never names an address or
// carries request data.
#[test]
fn connect_errors_have_distinct_fixed_display_texts() {
    let texts: Vec<String> = [
        upstream::ConnectError::Connect,
        upstream::ConnectError::ConnectLocal,
        upstream::ConnectError::LookupShed,
    ]
    .iter()
    .map(ToString::to_string)
    .collect();

    for text in &texts {
        assert_ne!(text, "", "the display text must not be empty");
        assert!(
            !text.bytes().any(|b| b.is_ascii_digit()),
            "{text:?} must not carry an address or a port"
        );
    }
    let distinct: std::collections::HashSet<_> = texts.iter().collect();
    assert_eq!(distinct.len(), texts.len(), "{texts:?}");
}

// The default cap is 16, clones of a `LookupLimit` share one set of permits, and a huge cap is
// clamped instead of panicking.
#[test]
fn lookup_limit_defaults_to_the_cap_shares_permits_between_clones_and_clamps() -> TestResult {
    assert_lookup_traits();
    let default_limit = LookupLimit::default();
    assert_eq!(default_limit.available(), 16);
    assert_eq!(default_limit.available(), LOOKUP_CAP);

    // Clamping to `Semaphore::MAX_PERMITS` means huge caps never panic.
    let clamped = LookupLimit::new(usize::MAX);
    assert!(clamped.available() > 0);
    assert!(clamped.try_acquire().is_some());

    let lookups = LookupLimit::new(1);
    let shared = lookups.clone();
    let permit = lookups
        .try_acquire()
        .ok_or("one lookup permit should be available")?;
    assert_eq!(shared.available(), 0, "clones share the same permits");
    assert!(
        shared.try_acquire().is_none(),
        "no second permit is available while the cap is held"
    );
    drop(permit);
    assert_eq!(lookups.available(), 1);
    assert_eq!(shared.available(), 1);
    Ok(())
}

// IP literals never touch the lookup permits, so an IP upstream connects at once while every permit
// is held.
#[tokio::test]
async fn ip_upstream_connects_while_every_lookup_permit_is_held() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let ip_upstream: Upstream = format!("http://{}", listener.local_addr()?).parse()?;

    let lookups = LookupLimit::new(1);
    let _held = lookups
        .try_acquire()
        .ok_or("one lookup permit should be available")?;

    // The outer bound only tells "never" from "late"; a connect that wrongly waited for a permit
    // would sit until the long connect timeout.
    let stream = timeout(
        IO_TIMEOUT,
        upstream::connect(&ip_upstream, Duration::from_secs(30), &lookups),
    )
    .await?;
    let stream = stream.map_err(|error| format!("IP connect failed: {error:?}"))?;
    let (_accepted, _) = timeout(IO_TIMEOUT, listener.accept()).await??;
    drop(stream);
    assert_eq!(lookups.available(), 0, "the held permit was never released");
    Ok(())
}

/// Polls `future` once with a waker that does nothing, so the test controls every later poll.
fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

// An attempt to a DNS-named upstream that finds no permit free waits for one under its `connect`
// deadline, and goes on to connect once a permit is returned.
#[tokio::test]
async fn connect_waits_for_a_lookup_permit_and_succeeds_once_one_is_free() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let dns_upstream: Upstream =
        format!("http://localhost:{}", listener.local_addr()?.port()).parse()?;

    let lookups = LookupLimit::new(1);
    let held = lookups
        .try_acquire()
        .ok_or("one lookup permit should be available")?;

    let mut attempt = pin!(upstream::connect(
        &dns_upstream,
        Duration::from_secs(10),
        &lookups
    ));
    assert!(
        poll_once(attempt.as_mut()).is_pending(),
        "an attempt that finds no permit free must wait for one, not fail"
    );

    drop(held);
    let stream = timeout(IO_TIMEOUT, attempt)
        .await?
        .map_err(|error| format!("connect failed after a permit was freed: {error:?}"))?;
    let (_accepted, _) = timeout(IO_TIMEOUT, listener.accept()).await??;
    drop(stream);
    assert_eq!(
        lookups.available(),
        1,
        "the permit is returned once the attempt is over"
    );
    Ok(())
}

// When the `connect` deadline expires while the attempt waits for a permit, it fails as
// `LookupShed`: the proxy is overloaded, the upstream is not at fault, and the request is answered
// 503 without a retry.
#[tokio::test]
async fn connect_is_lookup_shed_while_waiting_for_a_permit() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let dns_upstream: Upstream =
        format!("http://localhost:{}", listener.local_addr()?.port()).parse()?;

    let lookups = LookupLimit::new(1);
    let held = lookups
        .try_acquire()
        .ok_or("one lookup permit should be available")?;

    let connect_timeout = Duration::from_millis(150);
    let start = Instant::now();
    // The outer bound only tells "never" from "late".
    let result = timeout(
        IO_TIMEOUT,
        upstream::connect(&dns_upstream, connect_timeout, &lookups),
    )
    .await?;
    let elapsed = start.elapsed();

    assert_eq!(result.err(), Some(upstream::ConnectError::LookupShed));
    assert!(
        elapsed >= connect_timeout,
        "the attempt must wait out its whole deadline, waited {elapsed:?}"
    );
    assert_eq!(lookups.available(), 0, "the held permit is still held");
    drop(held);
    Ok(())
}

/// Starts a `connect`, reports whether its first poll left it waiting, and drops it.
fn queues_for_a_permit_then_is_dropped(upstream: &Upstream, lookups: &LookupLimit) -> bool {
    let mut attempt = pin!(upstream::connect(
        upstream,
        Duration::from_secs(10),
        lookups
    ));
    poll_once(attempt.as_mut()).is_pending()
}

// Waiting for a permit is cancel-safe. A `connect` dropped while queued leaves no permit taken and
// no waiter that could swallow a permit released later.
#[tokio::test]
async fn a_connect_dropped_while_waiting_for_a_permit_leaves_no_trace() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let dns_upstream: Upstream =
        format!("http://localhost:{}", listener.local_addr()?.port()).parse()?;

    let lookups = LookupLimit::default();
    let mut held = Vec::new();
    for _ in 0..LOOKUP_CAP {
        held.push(
            lookups
                .try_acquire()
                .ok_or("every permit should be available at the start")?,
        );
    }
    assert_eq!(lookups.available(), 0);

    assert!(
        queues_for_a_permit_then_is_dropped(&dns_upstream, &lookups),
        "the attempt must be queued for a permit"
    );

    // A queued waiter that outlived its future would take this permit when it is released; the
    // yield lets one that was detached onto another task run first.
    tokio::task::yield_now().await;
    drop(held.pop());
    assert_eq!(lookups.available(), 1);
    held.clear();
    assert_eq!(lookups.available(), LOOKUP_CAP);
    Ok(())
}
