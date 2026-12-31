//! Integration tests of passive ejection and fail-static.
//!
//! A dead upstream is a closed loopback port, a live one a mock that answers at once. Real
//! sockets on one current-thread runtime, time never paused, nothing sleeps: the cooldown is
//! never waited for, and the tests that must see it still running check that they finished well
//! inside it.

mod common;

use std::net::SocketAddr;
use std::time::Duration;

use common::{
    ConfigBuilder, Mock, ProxyHandle, Step, TestResult, closed_port, exchange, in_flight_drained,
    post_x, read_then, start_proxy,
};
use pinchline::state::{EjectionReason, UpstreamState};
use tokio::time::Instant;

/// Large enough for every body of these tests.
const MAX_BODY: u64 = 1024 * 1024;

/// The first cooldown of an upstream never ejected before.
const COOLDOWN: Duration = Duration::from_secs(5);

/// Requests sent at most before the dead upstream must have had its three failures; with two
/// upstreams and the rotation, far more than enough.
const ATTEMPTS: usize = 30;

/// A mock that answers every request `200 ok` at once.
fn live_mock() -> Mock {
    Mock::start(|_| read_then(Step::response(200, &[], b"ok")))
}

/// The default pool `main` of `upstreams`, in order.
async fn pool_proxy(upstreams: &[SocketAddr]) -> ProxyHandle {
    start_proxy(
        &ConfigBuilder::new()
            .default_pool("main")
            .pool("main", &[], upstreams)
            .max_body_bytes(MAX_BODY)
            .max_in_flight(4)
            .build(),
    )
    .await
}

// Three consecutive remote connect failures eject a dead upstream, once; from then on every request
// goes to the live one and the dead one is never dialed until its cooldown has passed.
#[tokio::test]
async fn dead_upstream_is_ejected_after_three_connect_failures() -> TestResult {
    let refused = closed_port()?;
    let dead = refused.addr();
    let live = live_mock();
    let proxy = pool_proxy(&[dead, live.addr()]).await;
    let dead_view = proxy.upstream_view(dead)?;

    // Retaken before every request until the third failure, so it ends up taken before the
    // request that brought it: the ejection is no earlier than `t0`, and `t0.elapsed()` at the
    // end bounds the time since the ejection from above.
    let mut t0 = Instant::now();
    let mut sent = 0;
    while dead_view.connect_errors() < 3 {
        assert!(
            sent < ATTEMPTS,
            "{sent} requests and only {} failures on dead",
            dead_view.connect_errors()
        );
        t0 = Instant::now();
        let (head, body) = exchange(&proxy, &post_x(b"{}")).await?;
        assert_eq!(
            (head.status, body.as_slice()),
            (200, b"ok".as_slice()),
            "a failure on dead is retried on live"
        );
        sent += 1;
    }

    assert_eq!(dead_view.connect_errors(), 3);
    assert_eq!(dead_view.state(), UpstreamState::Ejected);
    assert_eq!(dead_view.ejections(EjectionReason::Connect), 1);
    for reason in [
        EjectionReason::NoProgress,
        EjectionReason::Check,
        EjectionReason::Trial,
    ] {
        assert_eq!(dead_view.ejections(reason), 0, "{reason:?}");
    }
    assert_eq!(
        proxy.pools().fail_static("main"),
        Some(false),
        "live is Healthy"
    );

    let before = live.connections().len();
    for _ in 0..8 {
        let (head, body) = exchange(&proxy, &post_x(b"{}")).await?;
        assert_eq!((head.status, body.as_slice()), (200, b"ok".as_slice()));
    }
    assert_eq!(
        live.connections().len(),
        before + 8,
        "each request goes to live at once"
    );
    assert_eq!(
        dead_view.connect_errors(),
        3,
        "an ejected upstream is not dialed"
    );
    assert_eq!(dead_view.state(), UpstreamState::Ejected);
    // Past the cooldown a pick would promote dead and give it a trial, which also fails to
    // connect: the counts above would then prove nothing.
    assert!(t0.elapsed() < COOLDOWN, "too slow to check the cooldown");
    in_flight_drained(&proxy).await
}

// A single-upstream pool whose upstream is ejected keeps serving on it: the next request is still
// attempted, and the pool reports fail-static.
#[tokio::test]
async fn single_upstream_pool_keeps_serving_when_ejected() -> TestResult {
    let refused = closed_port()?;
    let dead = refused.addr();
    let proxy = pool_proxy(&[dead]).await;
    let dead_view = proxy.upstream_view(dead)?;
    assert_eq!(proxy.pools().fail_static("main"), Some(false));

    for attempt in 1..=3 {
        let (head, _) = exchange(&proxy, &post_x(b"{}")).await?;
        assert_eq!(head.status, 502, "attempt {attempt}: nowhere to retry");
        assert_eq!(dead_view.connect_errors(), attempt);
    }
    assert_eq!(dead_view.state(), UpstreamState::Ejected);
    assert_eq!(dead_view.ejections(EjectionReason::Connect), 1);
    assert_eq!(proxy.pools().fail_static("main"), Some(true));

    let (head, _) = exchange(&proxy, &post_x(b"{}")).await?;

    assert_eq!(
        head.status, 502,
        "the request is attempted on the ejected upstream, not shed"
    );
    assert_eq!(
        dead_view.connect_errors(),
        4,
        "fail-static: the ejected upstream is still dialed"
    );
    assert_eq!(
        dead_view.ejections(EjectionReason::Connect),
        1,
        "ejected once"
    );
    assert_eq!(proxy.pools().fail_static("main"), Some(true));
    in_flight_drained(&proxy).await
}
