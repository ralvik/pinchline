mod blocking_probe;
mod counting;
mod ejection;
mod future_size;
mod head_race;
mod head_timeout;
mod lookup_shed;
mod path_rules;
mod retry;
mod route_outcomes;
mod stop;
mod trial;

use std::convert::Infallible;
use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::sync::Arc;
use std::time::Duration;

use http::Request;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::io::{StallMark, UnreadMark};
use crate::metrics::RequestTimer;
use crate::pool::{Pool, Slot};
use crate::proxy::handle;
use crate::state::{LOOKUP_CAP, LookupPermit, Shared};
use crate::test_support::{TestResult, bounded, bounded_io, head_end};

/// Outer bound of one exchange; on a paused clock it only tells "never" from "late".
const DEADLINE: Duration = Duration::from_secs(60);

/// The status code, the `Retry-After` values and the body of one HTTP/1.1 response.
struct Answer {
    status: u16,
    retry_after: Vec<String>,
    body: Vec<u8>,
}

impl Answer {
    /// The `code` of the error body.
    fn code(&self) -> Result<String, Box<dyn std::error::Error>> {
        let json: serde_json::Value = serde_json::from_slice(&self.body)?;
        Ok(json["error"]["code"]
            .as_str()
            .ok_or("the body carries an error code")?
            .to_owned())
    }

    /// Asserts `503 server_overloaded` with one `Retry-After` of 1 to 3 seconds.
    fn assert_overloaded(&self, what: &str) -> TestResult {
        assert_eq!(self.status, 503, "{what}: status");
        assert_eq!(self.retry_after.len(), 1, "{what}: {:?}", self.retry_after);
        let seconds: u8 = self.retry_after[0].parse()?;
        assert!(
            (1..=3).contains(&seconds),
            "{what}: Retry-After is 1..=3, got {seconds}"
        );
        assert_eq!(self.code()?, "server_overloaded", "{what}: code");
        Ok(())
    }
}

fn parse_answer(raw: &[u8]) -> Result<Answer, Box<dyn std::error::Error>> {
    let split = head_end(raw).ok_or("the response has no end of head")?;
    let head = std::str::from_utf8(&raw[..split])?;
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .and_then(|line| line.split(' ').nth(1))
        .ok_or("the response has no status line")?
        .parse()?;
    let retry_after = lines
        .filter_map(|line| line.split_once(':'))
        .filter(|(name, _)| name.eq_ignore_ascii_case("retry-after"))
        .map(|(_, value)| value.trim().to_owned())
        .collect();
    Ok(Answer {
        status,
        retry_after,
        body: raw[split + 4..].to_vec(),
    })
}

/// Serves `request` with [`handle`] over an in-memory transport and returns the answer.
///
/// A `Request<Incoming>` only exists inside a hyper server connection, so one is served over a
/// duplex stream. The request must carry `connection: close`, so the connection ends with the
/// response; once this returns, the response has been dropped and its timer has recorded.
async fn serve(
    shared: &Arc<Shared>,
    request: String,
) -> Result<Answer, Box<dyn std::error::Error>> {
    let service = {
        let shared = Arc::clone(shared);
        service_fn(move |request: Request<Incoming>| {
            let shared = Arc::clone(&shared);
            async move {
                let timer = RequestTimer::start(&shared.metrics, &StallMark::new());
                Ok::<_, Infallible>(handle(request, &shared, timer, &UnreadMark::new()).await)
            }
        })
    };
    let (mut client, transport) = tokio::io::duplex(8 * 1024);
    let connection = http1::Builder::new().serve_connection(TokioIo::new(transport), service);
    let exchange = async move {
        client.write_all(request.as_bytes()).await?;
        let mut raw = Vec::new();
        client.read_to_end(&mut raw).await?;
        Ok::<_, std::io::Error>(raw)
    };
    let (served, exchanged) =
        tokio::time::timeout(DEADLINE, async { tokio::join!(connection, exchange) })
            .await
            .map_err(|_elapsed| "the request was never answered")?;
    served?;
    parse_answer(&exchanged?)
}

/// A `POST` to the chat endpoint with the JSON `body`, closing the connection after it.
fn post(body: &str) -> String {
    format!(
        "POST /v1/chat/completions HTTP/1.1\r\nhost: t\r\ncontent-type: application/json\r\n\
         content-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
}

/// A routed `POST` with a JSON body naming the model `m`, closing the connection after it.
fn routed_post() -> String {
    post(r#"{"model":"m"}"#)
}

/// A routed streaming `POST`: `stream: true` makes `ttft` the head deadline.
fn streaming_post() -> String {
    post(r#"{"model":"m","stream":true}"#)
}

/// A routed non-streaming `POST`: `stream: false` waits for its response head under
/// `request_total`.
fn unary_post() -> String {
    post(r#"{"model":"m","stream":false}"#)
}

/// A light `GET`, closing the connection after it.
fn light_get() -> String {
    "GET /v1/models HTTP/1.1\r\nhost: t\r\nconnection: close\r\n\r\n".to_owned()
}

/// A loopback listener that never accepts, so a test can tell whether anything connected.
///
/// Non-blocking: `accept` answers at once, with a pending connection or `WouldBlock`.
fn quiet_listener() -> std::io::Result<(TcpListener, SocketAddr)> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    listener.set_nonblocking(true)?;
    let addr = listener.local_addr()?;
    Ok((listener, addr))
}

/// Asserts that no connection is waiting on `listener`.
///
/// A connect completes in the kernel before the proxy's request goes on, so once the exchange
/// is over a connection the proxy made would already be in the accept queue.
fn assert_never_dialed(listener: &TcpListener, what: &str) {
    match listener.accept() {
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
        Ok((_, peer)) => panic!("{what}: the proxy connected from {peer}"),
        Err(error) => panic!("{what}: accept failed: {error}"),
    }
}

/// Takes `count` slots of `pool`, one per upstream when `count` is the number of upstreams:
/// each admission goes to the least loaded, which is one still without a slot.
async fn one_slot_each(pool: &Pool, count: usize) -> Result<Vec<Slot>, Box<dyn std::error::Error>> {
    let mut slots = Vec::with_capacity(count);
    for _ in 0..count {
        slots.push(
            pool.admit_slot()
                .await
                .map_err(|error| format!("admit: {error}"))?,
        );
    }
    Ok(slots)
}

/// Takes every lookup permit of `shared`, so a named upstream can only be shed.
fn hold_every_permit(shared: &Shared) -> Result<Vec<LookupPermit>, Box<dyn std::error::Error>> {
    let permits: Vec<_> = (0..LOOKUP_CAP)
        .map(|_| shared.lookup_limit.try_acquire())
        .collect::<Option<_>>()
        .ok_or("every lookup permit is free at the start")?;
    assert_eq!(shared.lookup_limit.available(), 0);
    Ok(permits)
}
