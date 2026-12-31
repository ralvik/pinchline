// `handle` is not reachable from `tests/` (private module, `pub(crate)`), so its size is checked
// here. The sibling futures are measured in tests/futures.rs.

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use http::{Request, Response};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::io::{StallMark, UnreadMark};
use crate::metrics::RequestTimer;
use crate::proxy::handle;
use crate::state::Shared;
use crate::test_support::{TestResult, bounded, head_end, minimal_config};

// `handle` measures 3008 bytes on Linux x86_64 with rustc 1.100.0 and `http` 1.6.0, in the debug
// test profile, and the test prints the current size. A failure means it outgrew the limit: look
// for a large value held across an `await` (a buffer, a request, a response) and box or shrink it.
// Raise the limit only after reading the diff that grew it, and update the size above with it.
const HANDLE_LIMIT: usize = 3500;
/// Outer bound of the exchange over the in-memory transport; it takes microseconds.
const DEADLINE: Duration = Duration::from_secs(10);

#[test]
fn handle_future_stays_small() -> TestResult {
    bounded(|| async {
        let config = minimal_config(&[], &["http://127.0.0.1:1"], "default_pool = \"main\"");
        let shared = Arc::new(Shared::new(&config));
        // Written by the service, read after the connection is over; nothing else shares it.
        let measured = Arc::new(AtomicUsize::new(0));

        // A `Request<Incoming>` only exists inside a hyper server connection, so one is served
        // over a duplex stream. The future is built from it and measured, never polled.
        let service = {
            let measured = Arc::clone(&measured);
            service_fn(move |request: Request<Incoming>| {
                let shared = Arc::clone(&shared);
                let measured = Arc::clone(&measured);
                async move {
                    let timer = RequestTimer::start(&shared.metrics, &StallMark::new());
                    let unread = UnreadMark::new();
                    let future = handle(request, &shared, timer, &unread);
                    measured.store(size_of_val(&future), Ordering::Relaxed);
                    drop(future);
                    Ok::<_, Infallible>(Response::new(Full::new(Bytes::new())))
                }
            })
        };
        let (mut client, transport) = tokio::io::duplex(8 * 1024);
        let connection = http1::Builder::new().serve_connection(TokioIo::new(transport), service);
        let exchange = async move {
            client
                .write_all(b"GET /v1/models HTTP/1.1\r\nhost: t\r\n\r\n")
                .await?;
            let mut received = Vec::new();
            let mut chunk = [0_u8; 256];
            while head_end(&received).is_none() {
                let n = client.read(&mut chunk).await?;
                if n == 0 {
                    return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof));
                }
                received.extend_from_slice(&chunk[..n]);
            }
            // Dropping the client ends the connection, and with it `connection`.
            Ok(())
        };
        // Only tells "never" from "late": a service that never answers must fail here, not hang.
        let (served, exchanged) =
            tokio::time::timeout(DEADLINE, async { tokio::join!(connection, exchange) })
                .await
                .map_err(|_elapsed| "the connection did not finish: the service never answered")?;
        exchanged?;
        served?;

        let size = measured.load(Ordering::Relaxed);
        eprintln!("handle: {size} bytes (limit {HANDLE_LIMIT})");
        assert!(size > 0, "the service never ran");
        assert!(
            size <= HANDLE_LIMIT,
            "handle future is {size} bytes, limit {HANDLE_LIMIT}"
        );
        Ok(())
    })
}
