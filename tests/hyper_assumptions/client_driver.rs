//! The client connection driven from the test task, as the proxy drives it.

use bytes::Bytes;
use http_body_util::{BodyExt, Empty};
use hyper::Request;
use hyper::body::Body;
use hyper::client::conn::http1 as client_http1;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpSocket, TcpStream};
use tokio::sync::oneshot;
use tokio::time::timeout;

use crate::support::{BigBody, Driver, Res, TestResult, WAIT, bind, chain, collect_body};

/// Reads from `stream` until the blank line that ends a message head.
async fn read_head(stream: &mut TcpStream) -> Res<Vec<u8>> {
    let mut head = Vec::new();
    let mut buf = [0_u8; 4096];
    while !head.windows(4).any(|window| window == b"\r\n\r\n") {
        let n = timeout(WAIT, stream.read(&mut buf)).await??;
        if n == 0 {
            return Err("peer closed before the end of the head".into());
        }
        head.extend_from_slice(&buf[..n]);
    }
    Ok(head)
}

/// Handshakes a client connection on `stream` and wraps its connection in a [`Driver`].
async fn handshake_driver<B>(stream: TcpStream) -> Res<(client_http1::SendRequest<B>, Driver)>
where
    B: Body + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let (sender, conn) = client_http1::handshake::<_, B>(TokioIo::new(stream)).await?;
    Ok((sender, Driver::new(conn)))
}

/// `GET /` for host `t`, optionally with `connection: close`.
fn get_root(connection_close: bool) -> Res<Request<Empty<Bytes>>> {
    let mut builder = Request::get("/").header("host", "t");
    if connection_close {
        builder = builder.header("connection", "close");
    }
    Ok(builder.body(Empty::new())?)
}

// ---------------------------------------------------------------------------------------
// Dropping the driver and the body closes the upstream socket
// ---------------------------------------------------------------------------------------

/// A `client::conn::http1` connection polled in the request's own task drives the I/O, and dropping
/// it with the response body closes the socket. Mutation: `std::mem::forget` on the driver leaves
/// the peer waiting until the timeout.
#[tokio::test]
async fn dropping_driver_and_body_closes_upstream_socket() -> TestResult {
    let (listener, addr) = bind().await?;

    let peer = async {
        let (mut stream, _) = listener.accept().await?;
        read_head(&mut stream).await?;
        stream
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\npartial")
            .await?;
        let mut buf = [0_u8; 64];
        // Closing the socket shows as EOF, or as a reset when unread bytes were pending.
        let read = timeout(WAIT, stream.read(&mut buf)).await?;
        Res::Ok(read)
    };

    let client = async {
        let stream = TcpStream::connect(addr).await?;
        let (mut sender, mut driver) = handshake_driver::<Empty<Bytes>>(stream).await?;
        let response = driver.run(sender.send_request(get_root(false)?)).await?;
        let mut body = response.into_body();
        let frame = driver
            .run(body.frame())
            .await
            .ok_or("the body ended before its first frame")??;
        let data = frame
            .into_data()
            .map_err(|_closed| "the first frame is not data")?;
        assert_eq!(&*data, b"partial");
        assert!(!driver.is_finished(), "the exchange must still be open");

        drop(body);
        drop(driver);
        drop(sender);
        Res::Ok(())
    };

    let (seen, client_result) = tokio::join!(peer, client);
    client_result?;
    match seen? {
        Ok(0) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::ConnectionReset => Ok(()),
        other => Err(format!("the peer did not see the socket close: {other:?}").into()),
    }
}

// ---------------------------------------------------------------------------------------
// The driver finishing is never, by itself, an outcome
// ---------------------------------------------------------------------------------------

/// What a client saw of an early response.
struct Early {
    status: u16,
    body: Vec<u8>,
    body_error: Option<String>,
    driver_error: Option<String>,
}

/// The peer answers with `response` (head and any body in one write) while the client is
/// still writing a 32 MiB body into deliberately tiny socket buffers, then closes with
/// request bytes unread, which fails the client's write.
///
/// The peer closes only once the client has the response head in hand, so hyper has certainly read
/// the response before the write fails. A response still unread when the failure surfaces may be
/// lost: hyper's driver reads, then writes, and a failed write goes to the pending request without
/// another read; on macOS a reset also discards what the socket had received. Whether the response
/// and the reset arriving together are told apart is a race, also on Linux, so it is never
/// asserted. The test synchronizes the peer because it measures hyper, not the kernel.
async fn early_response_during_large_request(response: &'static [u8]) -> Res<Early> {
    let (head_seen_tx, head_seen_rx) = oneshot::channel::<()>();
    let socket = TcpSocket::new_v4()?;
    socket.set_recv_buffer_size(4096)?;
    socket.bind("127.0.0.1:0".parse()?)?;
    let listener = socket.listen(16)?;
    let addr = listener.local_addr()?;

    let peer = async {
        let (mut stream, _) = listener.accept().await?;
        read_head(&mut stream).await?;
        stream.write_all(response).await?;
        timeout(WAIT, head_seen_rx)
            .await?
            .map_err(|_closed| "the client gave up before it had the response head")?;
        // Closing now leaves request bytes unread: the client's write fails.
        drop(stream);
        Res::Ok(())
    };

    let client = async {
        let socket = TcpSocket::new_v4()?;
        socket.set_send_buffer_size(4096)?;
        let stream = socket.connect(addr).await?;
        let (mut sender, mut driver) = handshake_driver::<BigBody>(stream).await?;
        let request = Request::post("/")
            .header("host", "t")
            .header("connection", "close")
            .body(BigBody::new(32 * 1024 * 1024))?;
        let response = driver.run(sender.send_request(request)).await?;
        head_seen_tx
            .send(())
            .map_err(|()| "the peer is gone before the response head was acknowledged")?;
        let status = response.status().as_u16();
        let mut body = response.into_body();
        let (data, body_error) = collect_body(&mut driver, &mut body).await;
        // Let the connection report how it ended, whatever the body said.
        timeout(WAIT, driver.wait_finished()).await?;
        let driver_error = driver
            .outcome
            .as_ref()
            .and_then(|outcome| outcome.as_ref().err())
            .map(|err| chain(err));
        Res::Ok(Early {
            status,
            body: data,
            body_error,
            driver_error,
        })
    };

    let (peer_result, early) = tokio::join!(peer, client);
    let early = early?;
    peer_result?;
    Ok(early)
}

/// The driver can complete in the very poll that delivers the response, and a response hyper has
/// already read is still there afterwards (hyper `client/conn/http1.rs`: the head travels through a
/// one-shot callback; `dispatch.rs`: `recv_msg` sends it before any error). Only that form is
/// guarded: a response still unread when a write fails or the connection is reset is not guaranteed
/// and is not asserted.
///
/// First half: a short response from a peer that closes at once with `FIN`, `Connection:
/// close`; the client has nothing to write, so the response is read before the close. Second
/// half: the peer answers, waits until the client holds the head, then closes while the client
/// is still writing a large body, so the response was read before the write failed.
#[tokio::test]
async fn driver_completing_with_the_head_still_yields_the_response() -> TestResult {
    for (response, expected) in [
        (
            &b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\nconnection: close\r\n\r\nhello"[..],
            &b"hello"[..],
        ),
        (
            &b"HTTP/1.1 204 No Content\r\nconnection: close\r\n\r\n"[..],
            &b""[..],
        ),
        (
            &b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"[..],
            &b""[..],
        ),
    ] {
        let (listener, addr) = bind().await?;
        let peer = async {
            let (mut stream, _) = listener.accept().await?;
            read_head(&mut stream).await?;
            stream.write_all(response).await?;
            drop(stream);
            Res::Ok(())
        };
        let client = async {
            let stream = TcpStream::connect(addr).await?;
            let (mut sender, mut driver) = handshake_driver::<Empty<Bytes>>(stream).await?;
            let response = driver.run(sender.send_request(get_root(true)?)).await?;
            // The connection completed in the poll that produced the response.
            assert!(
                driver.is_finished(),
                "the scenario needs the driver to complete first"
            );
            let status = response.status().as_u16();
            let mut body = response.into_body();
            let (data, body_error) = collect_body(&mut driver, &mut body).await;
            Res::Ok((status, data, body_error))
        };
        let (peer_result, outcome) = tokio::join!(peer, client);
        peer_result?;
        let (status, data, body_error) = outcome?;
        assert!(status == 200 || status == 204, "status {status}");
        assert_eq!(data, expected);
        assert_eq!(body_error, None);
    }

    // The peer answers with a short complete body and closes mid-request.
    let early = early_response_during_large_request(
        b"HTTP/1.1 413 Payload Too Large\r\ncontent-length: 5\r\nconnection: close\r\n\r\nsorry",
    )
    .await?;
    assert_eq!(early.status, 413);
    assert_eq!(early.body, b"sorry");
    assert_eq!(
        early.body_error, None,
        "a body read in full must be delivered"
    );
    // The scenario is real only if the request write failed and ended the driver in error.
    early
        .driver_error
        .expect("the request write must fail the driver");
    Ok(())
}

/// A body still incomplete when the driver ends in error is failed by hyper, while one already read
/// in full is delivered. The peer is synchronized as in the helper, so the head and the part of the
/// body that was sent are read before the failure.
///
/// hyper `proto/h1/dispatch.rs`: `poll_catch` sends `body error: connection error` to the
/// body sender before the error is handed to the user. The incomplete body is a `100` byte
/// `Content-Length` of which 7 bytes arrive; the complete one is the `sorry` of the test
/// above.
#[tokio::test]
async fn incomplete_body_is_failed_when_the_driver_errors() -> TestResult {
    let early = early_response_during_large_request(
        b"HTTP/1.1 413 Payload Too Large\r\ncontent-length: 100\r\nconnection: close\r\n\r\npartial",
    )
    .await?;
    assert_eq!(early.status, 413);
    let error = early
        .body_error
        .expect("an incomplete body must end with an error, not with a clean end");
    assert!(error.contains("body"), "unexpected body error: {error}");
    early
        .driver_error
        .expect("the request write must fail the driver");
    assert!(early.body.len() < 100, "the body cannot be complete");
    Ok(())
}

// ---------------------------------------------------------------------------------------
// Client write-half shutdown on a Connection: close response
// ---------------------------------------------------------------------------------------

/// When the response to a `Connection: close` request completes, hyper's client shuts its write
/// half down, so the peer reads EOF *before* it closes anything itself. Source:
/// `Dispatcher::poll_inner` calls `Conn::poll_shutdown` when the connection is done.
#[tokio::test]
async fn client_shuts_down_write_half_when_a_connection_close_response_completes() -> TestResult {
    let (listener, addr) = bind().await?;
    let (seen_tx, seen_rx) = oneshot::channel::<()>();

    let peer = async {
        let (mut stream, _) = listener.accept().await?;
        read_head(&mut stream).await?;
        stream
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok")
            .await?;
        // The peer neither closes nor writes more: only the client can end this read.
        let mut buf = [0_u8; 16];
        let n = timeout(WAIT, stream.read(&mut buf)).await??;
        // The signal goes out while this side still holds its socket open.
        seen_tx
            .send(())
            .map_err(|()| "the client side is gone before the EOF was seen")?;
        Res::Ok(n)
    };

    let client = async {
        let stream = TcpStream::connect(addr).await?;
        let (mut sender, mut driver) = handshake_driver::<Empty<Bytes>>(stream).await?;
        let response = driver.run(sender.send_request(get_root(true)?)).await?;
        let mut body = response.into_body();
        let (data, body_error) = collect_body(&mut driver, &mut body).await;
        assert_eq!(data, b"ok");
        assert_eq!(body_error, None);
        // Keep the connection, and the socket it owns, alive until the peer has seen the EOF.
        let mut seen_rx = seen_rx;
        timeout(WAIT, async {
            driver
                .run(async {
                    (&mut seen_rx).await.map_err(|_closed| "peer gave up")?;
                    Res::Ok(())
                })
                .await
        })
        .await??;
        Res::Ok(())
    };

    let (peer_result, client_result) = tokio::join!(peer, client);
    client_result?;
    assert_eq!(peer_result?, 0, "the peer must read a clean EOF, not data");
    Ok(())
}
