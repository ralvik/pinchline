//! Size of the futures on the hot path.
//!
//! A future is a state machine whose size is the sum of what it keeps across its `await` points,
//! and it is moved at every spawn and every `select!`. The futures are built, measured and dropped,
//! never polled: `size_of_val` of an unpolled future is its full size, and nothing runs. Their
//! `Send` bound is checked by `public_futures_are_send` in tests/server.rs.

use std::time::Duration;

use pinchline::config::Config;
use pinchline::server::{Server, serve_connection};
use pinchline::state::LookupLimit;
use pinchline::upstream::{connect, connect_until};

type TestResult = Result<(), Box<dyn std::error::Error>>;

// Each limit leaves headroom over the measured size (debug test profile; macOS, aarch64, 2026-11
// unless the limit names another platform). A failure means a future outgrew it: look for a large
// value held across an `await` (a buffer or a request on the stack) and box or shrink it. Raise a
// limit only after reading the diff that grew it, and update its measured size with it.
// `handle` is measured in `src/proxy/tests/future_size.rs` and `dispatch` in
// `src/upstream/tests/future_size.rs`.
/// Expected: 512 bytes for each of `connect` and `connect_until`; holds the deadline, the lookup
/// and the dial of each address. Both call the internal function directly, with no async layer
/// between, so `connect_until` costs no more than `connect`.
const CONNECT_LIMIT: usize = 660;
/// Measured over a duplex on Linux, `x86_64`, 2026-12: 1768 bytes.
///
/// That includes the `StallTimeoutIo` wrapper and its marks.
const SERVE_LIMIT: usize = 2400;

/// The upstream is only parsed and handed to futures that are never polled, so nothing listens
/// there.
fn config() -> Result<Config, Box<dyn std::error::Error>> {
    let text = "listen_addr = \"127.0.0.1:0\"\ndefault_pool = \"main\"\n\n\
                [pools.main]\nmodels = []\nupstreams = [\"http://127.0.0.1:1\"]\nmax_in_flight = 4\n";
    Ok(Config::parse(text, &|_| None)?)
}

#[tokio::test]
async fn hot_futures_stay_small() -> TestResult {
    let config = config()?;
    let upstream = config
        .pools
        .values()
        .next()
        .and_then(|pool| pool.upstreams.first())
        .ok_or("the test config has an upstream")?
        .clone();
    let server = Server::bind(config).await?;

    let lookups = LookupLimit::default();
    let connecting = connect(&upstream, Duration::from_secs(2), &lookups);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let connecting_until = connect_until(&upstream, deadline, &lookups);
    let (_client, transport) = tokio::io::duplex(1024);
    let serving = serve_connection(transport, &server);

    let sizes = [
        ("connect", size_of_val(&connecting), CONNECT_LIMIT),
        (
            "connect_until",
            size_of_val(&connecting_until),
            CONNECT_LIMIT,
        ),
        ("serve_connection", size_of_val(&serving), SERVE_LIMIT),
    ];
    for (name, size, limit) in sizes {
        eprintln!("{name}: {size} bytes (limit {limit})");
    }
    for (name, size, limit) in sizes {
        assert!(
            size <= limit,
            "{name} future is {size} bytes, limit {limit}"
        );
    }
    Ok(())
}
