// The body-budget reservation against a real socket and the real hyper client, without the proxy.
//
// Whether the charge outlives the queueing of the body depends on what hyper does with the
// chunk (its write strategy, when it drops a written buffer), which no type can show.

use std::future::poll_fn;
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use http::{HeaderValue, Request};
use tokio::io::AsyncReadExt as _;
use tokio::net::{TcpSocket, TcpStream};

use crate::config::ByteLimit;
use crate::state::BodyBudget;
use crate::test_support::{TestResult, bounded_io, head_end};
use crate::upstream::{RequestBody, dispatch};

/// The `Host` sent; nothing here reads it.
static HOST: HeaderValue = HeaderValue::from_static("up");
/// Far more than the socket buffers between the two ends can absorb, so the write blocks.
const BODY: usize = 8 * 1024 * 1024;
/// Small buffers on both ends, so the blocked write leaves most of the body in hyper's queue.
const SOCKET_BUF: u32 = 4 * 1024;
/// Polls in a row that must all stay pending: enough for hyper to write until it blocks.
const IDLE_POLLS: usize = 64;
/// Outer bound of each test; nothing here waits on a timer.
const DEADLINE: Duration = Duration::from_secs(10);

/// A connected pair, the upstream end never read unless the test reads it, and a request
/// whose body is charged in full to a fresh budget.
struct Pair {
    budget: BodyBudget,
    client: TcpStream,
    upstream: TcpStream,
    request: Request<RequestBody>,
}

async fn pair() -> Result<Pair, Box<dyn std::error::Error>> {
    let socket = TcpSocket::new_v4()?;
    // Set before `listen`, so the accepted socket inherits it.
    socket.set_recv_buffer_size(SOCKET_BUF)?;
    socket.bind(SocketAddr::from(([127, 0, 0, 1], 0)))?;
    let listener = socket.listen(1)?;
    let addr = listener.local_addr()?;
    let client = TcpSocket::new_v4()?;
    client.set_send_buffer_size(SOCKET_BUF)?;
    let (client, (upstream, _)) = tokio::try_join!(client.connect(addr), listener.accept())?;

    let len = u64::try_from(BODY)?;
    let budget = BodyBudget::new(ByteLimit::new(2 * len));
    let reservation = budget
        .try_reserve(len)
        .ok_or("a budget of twice the body has room for it")?;
    let request = Request::post("/v1/x").body(RequestBody::new(
        Bytes::from(vec![b'x'; BODY]),
        Some(reservation),
    ))?;
    Ok(Pair {
        budget,
        client,
        upstream,
        request,
    })
}

/// Polls `future` once, without waiting for it.
async fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    poll_fn(|cx| Poll::Ready(Pin::new(&mut *future).poll(cx))).await
}

/// Polls `future` until hyper can write no more, asserting it never completes.
async fn poll_until_blocked<F: Future + Unpin>(future: &mut F) -> TestResult {
    for _ in 0..IDLE_POLLS {
        if poll_once(future).await.is_ready() {
            return Err("dispatch completed, but the upstream never answers".into());
        }
        tokio::task::yield_now().await;
    }
    Ok(())
}

/// Waits until the upstream has received the head and the first body bytes, without
/// consuming them: hyper has then taken the body and queued it.
async fn body_reached(upstream: &TcpStream) -> TestResult {
    let mut buf = [0; 1024];
    loop {
        let n = upstream.peek(&mut buf).await?;
        let seen = &buf[..n];
        if head_end(seen).is_some_and(|end| seen.len() > end + 4) {
            return Ok(());
        }
        tokio::task::yield_now().await;
    }
}

#[test]
fn a_blocked_write_keeps_the_body_charged_until_its_last_byte_is_written() -> TestResult {
    bounded_io(|| async {
        tokio::time::timeout(DEADLINE, async {
            let Pair {
                budget,
                client,
                mut upstream,
                request,
            } = pair().await?;
            let len = u64::try_from(BODY)?;
            let mut dispatching = pin!(dispatch(client, request, &HOST));

            poll_until_blocked(&mut dispatching).await?;
            body_reached(&upstream).await?;
            assert_eq!(
                budget.used(),
                len,
                "hyper is writing the body, and the whole of it is still charged"
            );
            poll_until_blocked(&mut dispatching).await?;
            assert_eq!(
                budget.used(),
                len,
                "the charge holds while the upstream does not read"
            );

            // Read everything while driving the exchange. The upstream never answers, so
            // dispatch must not complete.
            let mut buf = vec![0; 64 * 1024];
            let mut head = Vec::new();
            let mut body = None;
            while body != Some(BODY) {
                let n = tokio::select! {
                    biased;
                    out = dispatching.as_mut() => {
                        return Err(format!("dispatch completed without a response: {out:?}").into());
                    }
                    n = upstream.read(&mut buf) => n?,
                };
                if n == 0 {
                    return Err("the connection closed before the whole body".into());
                }
                if let Some(received) = &mut body {
                    *received += n;
                } else {
                    head.extend_from_slice(&buf[..n]);
                    if let Some(end) = head_end(&head) {
                        body = Some(head.len() - end - 4);
                        head.truncate(end);
                    }
                }
            }
            let head = String::from_utf8(head)?.to_ascii_lowercase();
            assert!(
                head.contains(&format!("\r\ncontent-length: {BODY}")),
                "the body is framed by its length: {head}"
            );
            // Single-threaded: the poll that handed the last byte to the kernel has returned
            // before that byte could be read, and it dropped the chunk.
            assert_eq!(
                budget.used(),
                0,
                "every byte is written, nothing is charged"
            );
            assert!(
                poll_once(&mut dispatching).await.is_pending(),
                "the response is still awaited"
            );
            Ok(())
        })
        .await?
    })
}

#[test]
fn dropping_dispatch_releases_a_body_hyper_has_not_written() -> TestResult {
    bounded_io(|| async {
        tokio::time::timeout(DEADLINE, async {
            let Pair {
                budget,
                client,
                upstream,
                request,
            } = pair().await?;
            let mut dispatching = Box::pin(dispatch(client, request, &HOST));
            poll_until_blocked(&mut dispatching).await?;
            body_reached(&upstream).await?;
            assert_eq!(budget.used(), u64::try_from(BODY)?, "the body is charged");

            drop(dispatching);
            assert_eq!(budget.used(), 0, "the drop released the queued chunk");
            Ok(())
        })
        .await?
    })
}
