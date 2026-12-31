//! Slow-reader eviction through the whole proxy.

use std::time::Duration;

use crate::MAX_BODY;
use crate::common::{
    CloseKind, ConfigBuilder, Mock, RawClient, Step, TestResult, in_flight_drained, post_x,
    read_then, start_proxy,
};
use pinchline::metrics::Outcome;

/// Far more than the kernel can queue between the proxy and a client that never reads.
const RESPONSE: usize = 8 * 1024 * 1024;
/// `client_write_stall` of the test: short, so the eviction comes within a second or two.
const STALL: Duration = Duration::from_secs(1);
/// `SO_RCVBUF` of the client, so its kernel absorbs little of the response.
const CLIENT_RECV: u32 = 32 * 1024;
/// Bound on the upstream close: the stall, the kernel's own timeout on Linux and a wide margin.
/// Only tells "never" from "late".
const CLOSE_LIMIT: Duration = Duration::from_secs(10);

// A client that never reads is evicted, the request is recorded `slow_reader`, and the upstream is
// reset.
#[tokio::test]
async fn a_client_that_never_reads_is_counted_slow_reader() -> TestResult {
    let length = RESPONSE.to_string();
    let steps = read_then(vec![
        Step::head(200, &[("content-length", &length)]),
        Step::EmitRaw {
            total: RESPONSE,
            chunk: 64 * 1024,
            per_second: 0,
        },
        Step::Hold,
    ]);
    let mock = Mock::start(move |_| steps.clone());
    let toml = ConfigBuilder::new()
        .default_pool("main")
        .pool("main", &[], &[mock.addr()])
        .max_body_bytes(MAX_BODY)
        .client_write_stall(STALL)
        .build();
    let proxy = start_proxy(&toml).await;
    let mut client = RawClient::connect_with_recv_buffer(proxy.addr(), CLIENT_RECV).await?;
    assert!(client.recv_buffer_size()? >= usize::try_from(CLIENT_RECV)?);

    client.send(&post_x(b"{}")).await?;

    mock.wait_closed(0, CLOSE_LIMIT).await.map_err(|_late| {
        format!("the upstream was not closed within {CLOSE_LIMIT:?}: no eviction")
    })?;
    in_flight_drained(&proxy).await?;
    let pools = proxy.pools();
    assert_eq!(
        (
            pools.requests(Outcome::SlowReader),
            pools.requests(Outcome::ClientAborted)
        ),
        (1, 0),
        "(slow_reader, client_aborted)"
    );
    assert_eq!(mock.close_kind(0).await, CloseKind::Reset);
    drop(client);
    Ok(())
}
