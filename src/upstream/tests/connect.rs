// Unit tests for bounded DNS resolution, multi-address dialing, and error classification.

use std::io::{self, ErrorKind};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::task::Poll;
use std::time::Duration;

use tokio::net::TcpListener;

use crate::config::Upstream;
use crate::state::LookupLimit;
use crate::test_support::{TestResult, poll_once, run_bounded, run_bounded_io};
use crate::upstream::{
    ConnectError, DialError, Resolved, Waited, connect_with, dial, dial_all, dial_until,
    is_local_error, lookup_name, resolve,
};

/// Runs a blocking DNS lookup under `lookups`, keeping the permit until the OS call returns.
async fn resolve_blocking<F>(lookups: &LookupLimit, lookup: F) -> Result<Resolved, ConnectError>
where
    F: FnOnce() -> io::Result<Vec<SocketAddr>> + Send + 'static,
{
    let permit = lookups
        .try_acquire()
        .expect("the test frees a lookup permit before it resolves");
    resolve(permit, lookup).await
}

/// Waits until `lookups` has `expected` permits free; fails the test if that takes over 2 s.
async fn wait_for_permits(lookups: &LookupLimit, expected: usize) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while lookups.available() != expected {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the lookup permit must come back once the blocking lookup returns");
}

/// Keeps a lookup closure that blocks on its channel from outliving a failed test.
///
/// A panic in the test unwinds through the drop, which sends the release; otherwise a stuck
/// `spawn_blocking` task would hold the runtime open and hang the test run.
struct ReleaseOnDrop(mpsc::SyncSender<()>);

impl ReleaseOnDrop {
    /// Lets the blocked closure return, and fails if it already went away.
    fn release(&self) {
        self.0
            .send(())
            .expect("the stalled lookup closure is still waiting on the release channel");
    }
}

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        // Full means the release was sent, Disconnected means the closure ended: both are fine.
        let _ = self.0.try_send(());
    }
}

fn v6_addr() -> SocketAddr {
    SocketAddr::from((Ipv6Addr::LOCALHOST, 8001))
}

fn v4_addr() -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, 8001))
}

fn v4_second_addr() -> SocketAddr {
    SocketAddr::from((Ipv4Addr::new(127, 0, 0, 2), 8001))
}

// `dial_all` dials the addresses one after the other, so a single deadline wrapped around it cuts
// the sequence between addresses instead of restarting for each. The deadline here is written in
// the test; the one inside `connect` is checked by the integration test
// `connect_timeout_on_stalled_syn_returns_502_upstream_unavailable`.
#[test]
fn dial_all_dials_addresses_in_sequence_and_an_outer_deadline_cuts_between_them() {
    run_bounded(|| async {
        let addrs = [v6_addr(), v4_addr(), v4_second_addr()];
        let start = tokio::time::Instant::now();
        let mut tried = Vec::new();

        let work = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::time::sleep(Duration::from_millis(400)).await;
            dial_all(&addrs, |addr| {
                tried.push(addr);
                let attempt = tried.len();
                async move {
                    tokio::time::sleep(Duration::from_millis(700)).await;
                    if attempt < 3 {
                        Err(DialError::Remote)
                    } else {
                        Ok(addr)
                    }
                }
            })
            .await
        });
        let result = tokio::time::timeout(Duration::from_secs(60), work)
            .await
            .expect("paused-time connect timeout did not fire")
            .unwrap_or(Err(ConnectError::Connect));

        assert_eq!(result, Err(ConnectError::Connect));
        assert_eq!(
            start.elapsed(),
            Duration::from_secs(2),
            "timeout fires at the single connect deadline, before the 3rd dial finishes at 2.5 s"
        );
        assert_eq!(tried, addrs);
    });
}

#[test]
fn resolved_as_slice_exposes_single_and_many_addresses() {
    let first = v6_addr();
    let second = v4_addr();
    let third = v4_second_addr();

    assert_eq!(Resolved::One(second).as_slice(), &[second]);
    assert_eq!(
        Resolved::Many(vec![first, second, third]).as_slice(),
        &[first, second, third]
    );
}

// When an earlier address fails remotely (e.g. `::1` refused), dialing continues to the next
// address and skips any remaining addresses once one succeeds.
#[test]
fn dial_all_falls_through_remote_failure_to_next_address() {
    run_bounded(|| async {
        let addrs = [v6_addr(), v4_addr(), v4_second_addr()];
        let mut tried = Vec::new();

        let result = dial_all(&addrs, |addr| {
            tried.push(addr);
            async move {
                if addr == addrs[1] {
                    Ok(addr)
                } else {
                    Err(DialError::Remote)
                }
            }
        })
        .await;

        assert_eq!(result, Ok(addrs[1]));
        assert_eq!(tried, [addrs[0], addrs[1]]);
    });
}

// With the real `dial`, a refused connection (`ECONNREFUSED`, a remote failure) on the first
// address falls through to the next one, which is the connection that is returned.
#[test]
fn dial_all_with_real_sockets_skips_a_refused_address_for_a_live_one() {
    run_bounded_io(|| async {
        let live = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("a loopback port can be bound");
        let live_addr = live
            .local_addr()
            .expect("a bound listener has a local address");
        let refused = crate::test_support::closed_port();

        let stream = dial_all(&[refused.addr(), live_addr], dial)
            .await
            .expect("the second address accepts");

        assert_eq!(
            stream.peer_addr().expect("a connected stream has a peer"),
            live_addr
        );
        let (accepted, _) = live
            .accept()
            .await
            .expect("the live listener received the connection");
        assert_eq!(
            accepted.peer_addr().expect("an accepted stream has a peer"),
            stream
                .local_addr()
                .expect("a connected stream has a local address")
        );
    });
}

// `ECONNREFUSED` on every address classifies as a remote failure, `Connect`.
#[test]
fn dial_all_with_real_sockets_returns_connect_when_every_address_is_refused() {
    run_bounded_io(|| async {
        let first = crate::test_support::closed_port();
        let second = crate::test_support::closed_port();
        let addrs = [first.addr(), second.addr()];

        let result = dial_all(&addrs, dial).await;

        assert_eq!(result.err(), Some(ConnectError::Connect));
    });
}

// A local failure on an earlier address (e.g. IPv6 unavailable) still falls through.
#[test]
fn dial_all_falls_through_local_failure_to_next_address() {
    run_bounded(|| async {
        let addrs = [v6_addr(), v4_addr()];
        let mut tried = Vec::new();

        let result = dial_all(&addrs, |addr| {
            tried.push(addr);
            async move {
                if addr == addrs[1] {
                    Ok(addr)
                } else {
                    Err(DialError::Local)
                }
            }
        })
        .await;

        assert_eq!(result, Ok(addrs[1]));
        assert_eq!(tried, addrs);
    });
}

// Only when every address fails locally does the attempt classify as `ConnectLocal`.
#[test]
fn dial_all_returns_connect_local_when_every_address_fails_locally() {
    run_bounded(|| async {
        let addrs = [v6_addr(), v4_addr()];
        let mut tried = Vec::new();

        let result = dial_all(&addrs, |addr| {
            tried.push(addr);
            async { Err::<(), DialError>(DialError::Local) }
        })
        .await;

        assert_eq!(result, Err(ConnectError::ConnectLocal));
        assert_eq!(tried, addrs);
    });
}

// Any remote failure in a mixed local/remote sequence classifies as `Connect`.
#[test]
fn dial_all_returns_connect_when_local_precedes_remote_failure() {
    run_bounded(|| async {
        let addrs = [v6_addr(), v4_addr()];
        let mut tried = Vec::new();

        let result = dial_all(&addrs, |addr| {
            let first = tried.is_empty();
            tried.push(addr);
            async move {
                Err::<(), DialError>(if first {
                    DialError::Local
                } else {
                    DialError::Remote
                })
            }
        })
        .await;

        assert_eq!(result, Err(ConnectError::Connect));
        assert_eq!(tried, addrs);
    });
}

#[test]
fn dial_all_returns_connect_when_remote_precedes_local_failure() {
    run_bounded(|| async {
        let addrs = [v6_addr(), v4_addr()];
        let mut tried = Vec::new();

        let result = dial_all(&addrs, |addr| {
            let first = tried.is_empty();
            tried.push(addr);
            async move {
                Err::<(), DialError>(if first {
                    DialError::Remote
                } else {
                    DialError::Local
                })
            }
        })
        .await;

        assert_eq!(result, Err(ConnectError::Connect));
        assert_eq!(tried, addrs);
    });
}

#[test]
fn resolve_returns_connect_on_empty_dns_result_and_releases_permit() {
    run_bounded(|| async {
        let lookups = LookupLimit::new(1);

        let result = resolve_blocking(&lookups, || Ok(Vec::new())).await;

        assert_eq!(result.err(), Some(ConnectError::Connect));
        assert_eq!(lookups.available(), 1);
    });
}

#[test]
fn resolve_returns_connect_on_dns_io_error_and_releases_permit() {
    run_bounded(|| async {
        let lookups = LookupLimit::new(1);

        let result = resolve_blocking(&lookups, || Err(io::Error::other("dns failure"))).await;

        assert_eq!(result.err(), Some(ConnectError::Connect));
        assert_eq!(lookups.available(), 1);
    });
}

// A lookup that the stopping runtime cancels before it runs failed on the proxy's side, not the
// upstream's: it is `ConnectLocal`, which never counts toward ejection.
#[test]
fn resolve_returns_connect_local_when_the_stopping_runtime_cancels_the_lookup() -> TestResult {
    let runtime = tokio::runtime::Builder::new_current_thread().build()?;
    let stopping = runtime.handle().clone();
    // A blocking task spawned once the runtime is shutting down is cancelled without running.
    runtime.shutdown_background();
    let lookups = LookupLimit::new(1);
    let permit = lookups.try_acquire().ok_or("a lookup permit is free")?;
    let ran = Arc::new(AtomicBool::new(false));
    let lookup_ran = Arc::clone(&ran);
    let mut resolving = pin!(resolve(permit, move || {
        lookup_ran.store(true, Ordering::Relaxed);
        Ok(vec![SocketAddr::from((Ipv4Addr::LOCALHOST, 1))])
    }));

    let Poll::Ready(result) = ({
        let _context = stopping.enter();
        poll_once(resolving.as_mut())
    }) else {
        return Err("a cancelled lookup resolves at its first poll".into());
    };

    assert_eq!(result.err(), Some(ConnectError::ConnectLocal));
    assert!(
        !ran.load(Ordering::Relaxed),
        "a cancelled lookup never runs"
    );
    assert_eq!(
        lookups.available(),
        1,
        "the permit goes back with the lookup"
    );
    Ok(())
}

#[test]
fn is_local_error_matches_local_resource_errors() {
    for kind in [
        ErrorKind::AddrNotAvailable,
        ErrorKind::WouldBlock,
        ErrorKind::OutOfMemory,
    ] {
        assert!(is_local_error(kind), "{kind:?} must classify as local");
    }
}

#[test]
fn is_local_error_rejects_remote_errors() {
    for kind in [
        ErrorKind::ConnectionRefused,
        ErrorKind::TimedOut,
        ErrorKind::ConnectionReset,
    ] {
        assert!(!is_local_error(kind), "{kind:?} must classify as remote");
    }
}

// An attempt that found a permit free at once has the whole deadline; running out of time in the
// lookup blames the resolver, so it is `Connect`, and the permit stays with the lookup closure
// until the OS call returns.
#[test]
fn a_lookup_that_found_a_permit_free_and_times_out_is_connect() {
    run_bounded_io(|| async {
        let lookups = LookupLimit::new(1);
        let (release_tx, release_rx) = mpsc::sync_channel::<()>(1);
        let release = ReleaseOnDrop(release_tx);
        let deadline = tokio::time::Instant::now() + Duration::from_millis(50);

        // The outer bound only tells "never" from "late".
        let result = tokio::time::timeout(
            Duration::from_secs(60),
            lookup_name(deadline, &lookups, move || {
                let _ = release_rx.recv();
                Ok(vec![v4_addr()])
            }),
        )
        .await
        .expect("the attempt ends at its own deadline");

        assert_eq!(result.err(), Some(ConnectError::Connect));
        assert_eq!(
            lookups.available(),
            0,
            "the timed-out lookup must keep its permit while the OS call is blocked"
        );

        release.release();
        wait_for_permits(&lookups, 1).await;
    });
}

// An attempt that had to queue for its permit and then runs out of time in the lookup is blamed on
// the proxy, `ConnectLocal`: the wait is what used up the budget the lookup needed.
#[test]
fn a_lookup_that_waited_for_its_permit_and_times_out_is_connect_local() {
    run_bounded_io(|| async {
        let lookups = LookupLimit::new(1);
        let held = lookups
            .try_acquire()
            .expect("the only permit is free at the start");
        let (release_tx, release_rx) = mpsc::sync_channel::<()>(1);
        let release = ReleaseOnDrop(release_tx);
        // Generous, so that a loaded machine cannot pass the deadline before the release and the second
        // poll, which would end the attempt while it still waits.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);

        let mut attempt = pin!(lookup_name(deadline, &lookups, move || {
            let _ = release_rx.recv();
            Ok(vec![v4_addr()])
        }));
        assert!(
            poll_once(attempt.as_mut()).is_pending(),
            "the attempt must queue behind the held permit"
        );
        drop(held);
        // The outer bound only tells "never" from "late".
        let result = tokio::time::timeout(Duration::from_secs(60), attempt)
            .await
            .expect("the attempt ends at its own deadline");

        assert_eq!(result.err(), Some(ConnectError::ConnectLocal));
        assert_eq!(
            lookups.available(),
            0,
            "the timed-out lookup must keep its permit while the OS call is blocked"
        );

        release.release();
        wait_for_permits(&lookups, 1).await;
    });
}

// A permit granted at or after the deadline is returned at once, so the lookup never starts and the
// next attempt finds the permit free; the attempt never got to use the lookup, so it is
// `LookupShed` (503, no retry), not a `ConnectLocal` timeout.
#[test]
fn a_permit_granted_after_the_deadline_skips_the_lookup() {
    run_bounded(|| async {
        let lookups = LookupLimit::new(1);
        let held = lookups
            .try_acquire()
            .expect("the only permit is free at the start");
        let ran = Arc::new(AtomicBool::new(false));
        let ran_in_lookup = Arc::clone(&ran);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);

        let mut attempt = pin!(lookup_name(deadline, &lookups, move || {
            ran_in_lookup.store(true, Ordering::SeqCst);
            Ok(vec![v4_addr()])
        }));
        assert!(poll_once(attempt.as_mut()).is_pending());

        // Exactly to the deadline: a permit granted at it counts as late, not only one after it.
        tokio::time::advance(Duration::from_secs(1)).await;
        drop(held);
        let outcome = poll_once(attempt.as_mut());

        assert!(
            matches!(outcome, Poll::Ready(Err(ConnectError::LookupShed))),
            "an attempt that waited and is granted a permit at its deadline is shed by the lookup \
             queue, got {outcome:?}"
        );
        assert!(
            !ran.load(Ordering::SeqCst),
            "the lookup must not run once the deadline has passed"
        );
        assert_eq!(
            lookups.available(),
            1,
            "the late permit is returned at once"
        );
    });
}

// The dial gets what is left of the one deadline. Here 1.5 s went to waiting and the lookup, so a
// 1 s dial is cut at 2 s, not given a fresh timeout; with no wait the upstream is blamed.
#[test]
fn dial_until_shares_the_deadline_and_blames_the_upstream_when_it_did_not_wait() {
    run_bounded(|| async {
        let start = tokio::time::Instant::now();
        let deadline = start + Duration::from_secs(2);
        tokio::time::sleep(Duration::from_millis(1500)).await;

        let result = dial_until(&[v4_addr()], deadline, Waited::No, |addr| async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            Ok::<_, DialError>(addr)
        })
        .await;

        assert_eq!(result, Err(ConnectError::Connect));
        assert_eq!(
            start.elapsed(),
            Duration::from_secs(2),
            "the dial is cut at the shared deadline, not at 2.5 s or 3.5 s"
        );
    });
}

// An attempt that queued for its permit and then times out in the dial is blamed on the proxy,
// whose queue ate the time the dial needed.
#[test]
fn dial_until_times_out_as_local_when_the_attempt_waited() {
    run_bounded(|| async {
        let start = tokio::time::Instant::now();
        let deadline = start + Duration::from_secs(2);
        tokio::time::sleep(Duration::from_millis(1500)).await;

        let result = dial_until(&[v4_addr()], deadline, Waited::Yes, |addr| async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            Ok::<_, DialError>(addr)
        })
        .await;

        assert_eq!(result, Err(ConnectError::ConnectLocal));
        assert_eq!(start.elapsed(), Duration::from_secs(2));
    });
}

// A refusal is the upstream's answer, so it is `Connect` even when the attempt had to wait for its
// permit.
#[test]
fn a_refused_dial_after_waiting_is_still_connect() {
    run_bounded(|| async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        let addrs = [v6_addr(), v4_addr()];

        let result = dial_until(&addrs, deadline, Waited::Yes, |_addr| async {
            Err::<SocketAddr, _>(DialError::Remote)
        })
        .await;

        assert_eq!(result, Err(ConnectError::Connect));
    });
}

// The wait for a permit is what the attempt reports, so that a later timeout in the dial is blamed
// on the proxy and not on the upstream.
#[test]
fn a_lookup_that_waited_for_its_permit_reports_waited() {
    run_bounded(|| async {
        let lookups = LookupLimit::new(1);
        let held = lookups
            .try_acquire()
            .expect("the only permit is free at the start");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);

        let mut attempt = pin!(lookup_name(deadline, &lookups, || Ok(vec![v4_addr()])));
        assert!(
            poll_once(attempt.as_mut()).is_pending(),
            "the attempt must queue behind the held permit"
        );
        drop(held);
        let (_, waited) = tokio::time::timeout(Duration::from_secs(10), attempt)
            .await
            .expect("the lookup runs once the permit is free")
            .expect("the lookup finds an address");

        assert_eq!(waited, Waited::Yes);
    });
}

#[test]
fn a_lookup_with_a_free_permit_reports_not_waited() {
    run_bounded(|| async {
        let lookups = LookupLimit::new(1);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);

        let (_, waited) = lookup_name(deadline, &lookups, || Ok(vec![v4_addr()]))
            .await
            .expect("the lookup finds an address");

        assert_eq!(waited, Waited::No);
    });
}

/// Runs `connect_with` against the upstream at `url` and `lookups`, with a dial that takes
/// `dial_time` and then succeeds, and reports the result with the time it took.
///
/// With `hold_permit`, a lookup permit is taken first and released after the attempt has queued
/// and 1.5 s have passed, so a lookup starts at 1.5 s of the 2 s deadline; it needs a `lookups`
/// of one permit to queue. The real `localhost` lookup runs on the blocking pool, and the paused
/// clock waits for it.
async fn connect_with_a_slow_dial(
    url: &str,
    lookups: &LookupLimit,
    hold_permit: bool,
    dial_time: Duration,
) -> (Result<(), ConnectError>, Duration) {
    let upstream = url
        .parse::<Upstream>()
        .expect("the test gives a valid upstream URL");
    let held = hold_permit.then(|| {
        lookups
            .try_acquire()
            .expect("the only permit is free at the start")
    });
    let start = tokio::time::Instant::now();

    let mut attempt = pin!(connect_with(
        &upstream,
        start + Duration::from_secs(2),
        lookups,
        |_addr| async move {
            tokio::time::sleep(dial_time).await;
            Ok::<(), DialError>(())
        },
    ));
    assert!(
        poll_once(attempt.as_mut()).is_pending(),
        "the attempt waits for a permit or for the lookup"
    );
    if hold_permit {
        tokio::time::advance(Duration::from_millis(1500)).await;
    }
    drop(held);
    // The outer bound only tells "never" from "late".
    let result = tokio::time::timeout(Duration::from_secs(60), attempt)
        .await
        .expect("the attempt ends at its own deadline");

    (result, start.elapsed())
}

// An attempt that queued is blamed on the proxy for a timeout anywhere after the wait, the dial
// included, and the dial gets what is left of the one deadline: 1 s of dialing from 1.5 s would end
// at 2.5 s and succeed if it had a deadline of its own.
#[test]
fn a_waited_attempt_that_runs_out_in_the_dial_is_connect_local() {
    run_bounded(|| async {
        let (result, elapsed) = connect_with_a_slow_dial(
            "http://localhost:8001",
            &LookupLimit::new(1),
            true,
            Duration::from_secs(1),
        )
        .await;

        assert_eq!(result, Err(ConnectError::ConnectLocal));
        assert_eq!(elapsed, Duration::from_secs(2));
    });
}

// An attempt that found its permit free has the whole deadline, and a timeout in the dial is the
// upstream's fault.
#[test]
fn a_free_permit_attempt_that_runs_out_in_the_dial_is_connect() {
    run_bounded(|| async {
        let (result, elapsed) = connect_with_a_slow_dial(
            "http://localhost:8001",
            &LookupLimit::new(1),
            false,
            Duration::from_secs(3),
        )
        .await;

        assert_eq!(result, Err(ConnectError::Connect));
        assert_eq!(elapsed, Duration::from_secs(2));
    });
}

// An IP literal never touches the lookup permits, so it never queues and a timeout in its dial is
// the upstream's fault, `Connect`. Counted as a wait it would be `ConnectLocal`, and a dead IP
// upstream would never be ejected.
#[test]
fn an_ip_attempt_that_runs_out_in_the_dial_is_connect() {
    run_bounded(|| async {
        let lookups = LookupLimit::default();
        let permits = lookups.available();

        let (result, elapsed) = connect_with_a_slow_dial(
            "http://127.0.0.1:8001",
            &lookups,
            false,
            Duration::from_secs(3),
        )
        .await;

        assert_eq!(result, Err(ConnectError::Connect));
        assert_eq!(elapsed, Duration::from_secs(2));
        assert_eq!(
            lookups.available(),
            permits,
            "an IP literal takes no lookup permit"
        );
    });
}

// `deadline_after` must saturate to `FAR_FUTURE` rather than panicking on `Instant + Duration`
// when `connect` is called with `Duration::MAX`.
#[test]
fn connect_with_duration_max_on_ip_literal_does_not_panic() {
    run_bounded_io(|| async {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("bind loopback listener");
        let addr = listener
            .local_addr()
            .expect("listener has a bound local address");
        let upstream: Upstream = format!("http://{addr}")
            .parse()
            .expect("loopback address is a valid upstream URL");
        let lookups = LookupLimit::default();

        let _stream = crate::upstream::connect(&upstream, Duration::MAX, &lookups)
            .await
            .expect("connect with Duration::MAX succeeds");
    });
}

// `connect_until` takes the caller's own deadline, so a check that runs out of time behind the
// lookup permits ends at that instant and not a timer tick later. The only permit is held, so the
// lookup never runs and no socket is involved: the result and the time are exact.
#[test]
fn connect_until_never_outlives_its_deadline() {
    run_bounded(|| async {
        let upstream: Upstream = "http://localhost:8001"
            .parse()
            .expect("the test gives a valid upstream URL");
        let lookups = LookupLimit::new(1);
        let _held = lookups
            .try_acquire()
            .expect("the only permit is free at the start");

        for budget in [Duration::from_millis(1_500), Duration::ZERO] {
            let start = tokio::time::Instant::now();
            let deadline = start + budget;

            let result = tokio::time::timeout(
                Duration::from_secs(60),
                crate::upstream::connect_until(&upstream, deadline, &lookups),
            )
            .await
            .expect("the attempt ends at its own deadline");

            assert_eq!(
                result.map(|_stream| ()),
                Err(ConnectError::LookupShed),
                "{budget:?}: out of time waiting for the permit"
            );
            assert_eq!(
                start.elapsed(),
                budget,
                "{budget:?}: it ends at the deadline it was given, no later"
            );
        }
    });
}
