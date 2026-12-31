// `dispatch` is not reachable from `tests/` (crate-private, `pub(crate)`), so its size is checked
// here. The sibling futures are measured in `tests/futures.rs`.

use bytes::Bytes;
use http::{HeaderValue, Request};
use tokio::net::{TcpListener, TcpStream};

use crate::test_support::{TestResult, bounded_io};
use crate::upstream::{RequestBody, dispatch};

// Measured: 768 bytes on Linux `x86_64` with rustc 1.100.0 and `http` 1.6.0, in the debug test
// profile. A failure means a future outgrew it: look for a large value held across an `await` (a
// buffer or a request on the stack) and box or shrink it. Raise a limit only after reading the
// diff that grew it, and update its measured size with it.
const DISPATCH_LIMIT: usize = 1300;

#[test]
fn dispatch_future_stays_small() -> TestResult {
    bounded_io(|| async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let stream = TcpStream::connect(listener.local_addr()?).await?;
        let request = Request::builder()
            .uri("/v1/x")
            .body(RequestBody::new(Bytes::new(), None))?;
        let host = HeaderValue::from_static("up");
        let dispatching = dispatch(stream, request, &host);
        let size = size_of_val(&dispatching);
        eprintln!("dispatch: {size} bytes (limit {DISPATCH_LIMIT})");
        assert!(
            size <= DISPATCH_LIMIT,
            "dispatch future is {size} bytes, limit {DISPATCH_LIMIT}"
        );
        Ok(())
    })
}
