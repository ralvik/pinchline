//! Accept-error decision: one synchronous function decides the kind, the delay and whether to log,
//! so it is tested without a socket and without time.
//!
//! Time is never waited for: `Instant`s are built by adding `Duration`s to one
//! `Instant::now()`.

use std::io::{self, ErrorKind};
use std::time::{Duration, Instant};

use pinchline::metrics::AcceptKind;
use pinchline::server::AcceptState;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// Kinds that concern only the connection being accepted. The last three are how Linux reports a
/// network error already pending on that connection.
const CONNECTION_ONLY: [ErrorKind; 7] = [
    ErrorKind::ConnectionAborted,
    ErrorKind::ConnectionReset,
    ErrorKind::ConnectionRefused,
    ErrorKind::Interrupted,
    ErrorKind::NetworkDown,
    ErrorKind::NetworkUnreachable,
    ErrorKind::HostUnreachable,
];

/// EMFILE, ENFILE, ENOBUFS and ENOMEM of the platform; empty where they are not known.
fn resource_errnos() -> Vec<i32> {
    // EMFILE, ENFILE and ENOMEM are the same on Linux and macOS; ENOBUFS is not.
    #[cfg_attr(
        not(any(target_os = "linux", target_os = "macos")),
        expect(
            unused_mut,
            reason = "nothing is added on platforms without known numbers"
        )
    )]
    let mut errnos = Vec::new();
    #[cfg(target_os = "linux")]
    errnos.extend([24, 23, 105, 12]);
    #[cfg(target_os = "macos")]
    errnos.extend([24, 23, 55, 12]);
    errnos
}

// Classification by exclusion: seven connection-only kinds are `other`, everything else backs off.
#[test]
fn accept_errors_are_classified_resource_or_other() {
    let now = Instant::now();

    for kind in CONNECTION_ONLY {
        let decision = AcceptState::new().on_error(&io::Error::from(kind), now);
        assert_eq!(decision.kind, AcceptKind::Other, "{kind:?}");
    }

    // Anything outside that list backs off, including kinds the proxy never heard of.
    let others = [
        ErrorKind::Other,
        ErrorKind::OutOfMemory,
        ErrorKind::PermissionDenied,
        ErrorKind::NotFound,
        ErrorKind::AddrInUse,
        ErrorKind::TimedOut,
        ErrorKind::BrokenPipe,
        ErrorKind::InvalidInput,
        ErrorKind::UnexpectedEof,
    ];
    for kind in others {
        let decision = AcceptState::new().on_error(&io::Error::from(kind), now);
        assert_eq!(decision.kind, AcceptKind::Resource, "{kind:?}");
    }

    // `Uncategorized` cannot be named on stable; raw OS errors reach it (EMFILE first).
    for errno in resource_errnos() {
        let err = io::Error::from_raw_os_error(errno);
        let decision = AcceptState::new().on_error(&err, now);
        assert_eq!(decision.kind, AcceptKind::Resource, "errno {errno}: {err}");
    }
}

// 50, 100, 200, 400, 800 ms, then a fixed 1 s; a success starts over from 50 ms.
#[test]
fn backoff_doubles_from_50ms_to_1s_and_resets() {
    let now = Instant::now();
    let err = io::Error::from(ErrorKind::Other);
    let mut state = AcceptState::new();

    let delays: Vec<_> = (0..9).map(|_| state.on_error(&err, now).delay).collect();
    let expected = [50, 100, 200, 400, 800, 1000, 1000, 1000, 1000].map(|n| Some(ms(n)));
    assert_eq!(delays, expected, "50 ms doubling, then a fixed 1 s");

    state.on_success();
    assert_eq!(
        state.on_error(&err, now).delay,
        Some(ms(50)),
        "a success starts the sequence over"
    );
    assert_eq!(state.on_error(&err, now).delay, Some(ms(100)));
}

// The same sequence seen as properties: never shrinks, never above 1 s, reaches it.
#[test]
fn backoff_is_monotonic_and_capped() {
    let now = Instant::now();
    let err = io::Error::from(ErrorKind::Other);
    let mut state = AcceptState::default();

    let mut previous = Duration::ZERO;
    for step in 0..64 {
        let delay = state
            .on_error(&err, now)
            .delay
            .expect("a resource error always delays");
        assert!(
            delay >= previous,
            "step {step}: shrank from {previous:?} to {delay:?}"
        );
        assert!(
            delay <= Duration::from_secs(1),
            "step {step}: {delay:?} above 1 s"
        );
        previous = delay;
    }
    assert_eq!(previous, Duration::from_secs(1));
}

// The log window is one second, measured from the last line actually logged.
#[test]
fn resource_error_logs_at_most_once_per_second() {
    let t0 = Instant::now();
    let err = io::Error::from(ErrorKind::Other);
    let mut state = AcceptState::new();

    assert!(state.on_error(&err, t0).log, "the first error is logged");
    assert!(!state.on_error(&err, t0 + ms(1)).log);
    assert!(!state.on_error(&err, t0 + ms(999)).log);
    assert!(
        state.on_error(&err, t0 + ms(1000)).log,
        "exactly one second later: now - last >= 1 s"
    );

    // The window restarts from the line that was logged, not from the ones that were skipped.
    assert!(!state.on_error(&err, t0 + ms(1500)).log);
    assert!(!state.on_error(&err, t0 + ms(1999)).log);
    assert!(state.on_error(&err, t0 + ms(2000)).log);

    // A success resets the backoff only; it does not reopen the logging window.
    state.on_success();
    assert!(!state.on_error(&err, t0 + ms(2010)).log);
}

// Connection-only errors continue at once, silently, and leave no trace in the state.
#[test]
fn other_errors_never_delay_or_log() {
    let t0 = Instant::now();
    let resource = io::Error::from(ErrorKind::Other);
    let mut state = AcceptState::new();

    for (i, kind) in (0_u64..).zip(CONNECTION_ONLY.iter().cycle().take(40)) {
        let decision = state.on_error(&io::Error::from(*kind), t0 + ms(i * 700));
        assert_eq!(decision.kind, AcceptKind::Other, "{kind:?}");
        assert_eq!(decision.delay, None, "{kind:?}: continue immediately");
        assert!(!decision.log, "{kind:?}: counted, never logged");
    }

    // The first resource error afterwards is still the first: no backoff step, no log used.
    let first = state.on_error(&resource, t0 + ms(40 * 700));
    assert_eq!(first.delay, Some(ms(50)));
    assert!(first.log);
}

// The Linux errors "already pending on the connection being accepted" map to the three new kinds
// and are `other`; the rest of that family has no kind of its own (or shares one with errors that
// can persist), so it stays in the backing-off class. The numbers are those of x86_64 and aarch64;
// other Linux architectures (mips, sparc, alpha) number them differently.
#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
#[test]
fn linux_pending_network_errors_are_classified_by_errno() {
    let now = Instant::now();

    // ENETDOWN, ENETUNREACH, EHOSTUNREACH: they consume the connection, so continuing cannot spin.
    for (errno, name) in [
        (100, "ENETDOWN"),
        (101, "ENETUNREACH"),
        (113, "EHOSTUNREACH"),
    ] {
        let err = io::Error::from_raw_os_error(errno);
        let decision = AcceptState::new().on_error(&err, now);
        assert_eq!(decision.kind, AcceptKind::Other, "{name}: {err}");
        assert_eq!(decision.delay, None, "{name}: continue immediately");
        assert!(!decision.log, "{name}: counted, never logged");
    }

    // EPROTO, ENOPROTOOPT, EHOSTDOWN, ENONET, EOPNOTSUPP: a 50 ms pause and a count as `resource`.
    for (errno, name) in [
        (71, "EPROTO"),
        (92, "ENOPROTOOPT"),
        (112, "EHOSTDOWN"),
        (64, "ENONET"),
        (95, "EOPNOTSUPP"),
    ] {
        let err = io::Error::from_raw_os_error(errno);
        let decision = AcceptState::new().on_error(&err, now);
        assert_eq!(decision.kind, AcceptKind::Resource, "{name}: {err}");
        assert_eq!(decision.delay, Some(ms(50)), "{name}: backs off");
    }
}

// A socket whose options cannot be set is counted as `other`, closed at once (no delay) and logged
// at most once per second through the limiter that resource errors use, without moving the backoff.
#[test]
fn untunable_socket_is_other_logged_once_per_second_without_delay() {
    let t0 = Instant::now();

    // Alone: `other`, no delay, one log line per second measured from the last line logged.
    let mut state = AcceptState::new();
    let first = state.on_tune_error(t0);
    assert_eq!(first.kind, AcceptKind::Other);
    assert_eq!(first.delay, None, "continue immediately");
    assert!(first.log, "the first one is logged");
    for (at, logged) in [
        (1, false),
        (999, false),
        (1000, true),
        (1999, false),
        (2000, true),
    ] {
        let decision = state.on_tune_error(t0 + ms(at));
        assert_eq!(decision.kind, AcceptKind::Other, "at {at} ms");
        assert_eq!(decision.delay, None, "at {at} ms");
        assert_eq!(decision.log, logged, "at {at} ms");
    }

    // One window for both: a resource error just logged silences a tune error, and the other way.
    let resource = io::Error::from(ErrorKind::Other);
    let mut state = AcceptState::new();
    assert!(state.on_error(&resource, t0).log);
    assert!(
        !state.on_tune_error(t0 + ms(500)).log,
        "inside the window of a logged resource error"
    );
    assert!(
        state.on_tune_error(t0 + ms(1000)).log,
        "the window of the resource error is over"
    );
    assert!(
        !state.on_error(&resource, t0 + ms(1500)).log,
        "inside the window of a logged tune error"
    );
    assert!(state.on_error(&resource, t0 + ms(2000)).log);
    assert!(
        !state.on_tune_error(t0 + ms(2500)).log,
        "and the window restarts from the resource error logged at 2000 ms"
    );

    // The backoff is not touched, in either direction: no step is taken and none is reset.
    let mut state = AcceptState::new();
    for _ in 0..5 {
        assert_eq!(state.on_tune_error(t0).kind, AcceptKind::Other);
    }
    assert_eq!(
        state.on_error(&resource, t0).delay,
        Some(ms(50)),
        "tune errors before the first resource error take no step"
    );
    assert_eq!(state.on_error(&resource, t0).delay, Some(ms(100)));
    for _ in 0..5 {
        assert_eq!(state.on_tune_error(t0).kind, AcceptKind::Other);
    }
    assert_eq!(
        state.on_error(&resource, t0).delay,
        Some(ms(200)),
        "tune errors in between neither reset nor advance the sequence"
    );
}
