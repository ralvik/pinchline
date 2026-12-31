//! Memory bound under slow readers: the peak resident set of the process barely moves while twenty
//! clients stall on large responses.
//!
//! Alone in its binary, so no other test moves the peak, and with the production allocator, or it
//! would measure the system one. Real sockets, time never paused, every wait an event under an
//! outer bound. Linux only: the peak resident set is read from `/proc/self/status`.
#![cfg(target_os = "linux")]

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

mod common;

use std::time::Duration;

use common::{ConfigBuilder, Mock, RawClient, Step, TestResult, post_x, read_then, start_proxy};
use tokio::time::timeout;

/// Clients that stall at once after the warm-up.
const STREAMS: usize = 20;
/// Response per stream: 320 MiB in all, if the proxy kept each one.
const RESPONSE: usize = 16 * 1024 * 1024;
/// Allowed growth of the peak resident set over the twenty streams.
const GROWTH: u64 = 32 * 1024 * 1024;
/// Bound on all the closes: the 3 s stall plus scheduling of twenty streams.
const CLOSE_LIMIT: Duration = Duration::from_secs(30);

/// Peak resident set of this process (`VmHWM`), in bytes.
fn peak_rss() -> TestResult<u64> {
    let status = std::fs::read_to_string("/proc/self/status")?;
    let line = status
        .lines()
        .find(|line| line.starts_with("VmHWM:"))
        .ok_or("no VmHWM in /proc/self/status")?;
    let kib: u64 = line
        .trim_start_matches("VmHWM:")
        .trim()
        .trim_end_matches("kB")
        .trim()
        .parse()?;
    Ok(kib * 1024)
}

/// A client that never reads, with a 32 KiB receive buffer, whose request has been sent.
async fn stalled_client(addr: std::net::SocketAddr) -> TestResult<RawClient> {
    let mut client = RawClient::connect_with_recv_buffer(addr, 32 * 1024).await?;
    client.send(&post_x(b"{}")).await?;
    Ok(client)
}

// Twenty stalled streams of 16 MiB raise the peak resident set by at most 32 MiB, and each stream's
// flow stopped at least 1 s before its eviction. The RSS is asserted first, so a proxy that buffers
// whole responses fails on memory and not on the plateau.
#[tokio::test]
async fn chaos_rss_stays_flat_while_stalled() -> TestResult {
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
        .client_write_stall(Duration::from_secs(3))
        .build();
    let proxy = start_proxy(&toml).await;

    // Warm-up: one stalled stream to its close, so allocator and runtime reach their steady size.
    let warm = stalled_client(proxy.addr()).await?;
    mock.wait_closed(0, CLOSE_LIMIT).await?;
    drop(warm);
    let before = peak_rss()?;

    let mut clients = Vec::with_capacity(STREAMS);
    for _ in 0..STREAMS {
        clients.push(stalled_client(proxy.addr()).await?);
    }
    let mut closes = Vec::with_capacity(STREAMS);
    timeout(CLOSE_LIMIT, async {
        for idx in 1..=STREAMS {
            closes.push(mock.wait_closed(idx, CLOSE_LIMIT).await?);
        }
        Ok::<_, tokio::time::error::Elapsed>(())
    })
    .await??;
    let after = peak_rss()?;

    let growth = after.saturating_sub(before);
    eprintln!("VmHWM {before} -> {after} bytes, growth {growth}");
    assert!(
        growth <= GROWTH,
        "the peak resident set grew by {growth} bytes over {STREAMS} stalled streams, limit {GROWTH}"
    );
    let records = mock.connections();
    for (idx, closed) in (1..=STREAMS).zip(&closes) {
        let last_write = records[idx]
            .last_write_at
            .ok_or("the mock wrote on every stream")?;
        let plateau = closed.at.saturating_duration_since(last_write);
        assert!(
            plateau >= Duration::from_secs(1),
            "stream {idx}: the flow must stop before the close, last write {plateau:?} before it"
        );
    }
    drop(clients);
    Ok(())
}
