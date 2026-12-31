//! A stream that a test holds open: the engine that gates its second event, and the client steps
//! that send the request and read the two halves.

use std::sync::Arc;

use tokio::sync::Notify;

use super::{
    Mock, ProxyHandle, RawClient, Step, TestResult, client_sending, read_all_chunks, read_then,
};

/// The event of a gated stream that is sent at once.
pub const FIRST: &[u8] = b"data: {\"n\":1}\n\n";
/// The event of a gated stream that is sent once its gate opens.
pub const SECOND: &[u8] = b"data: {\"n\":2}\n\n";

/// The script of a connection that streams two events, the second once `gate` opens.
///
/// The events are [`FIRST`] and [`SECOND`]; the stream then ends.
pub fn gated_stream(gate: Arc<Notify>) -> Vec<Step> {
    read_then(vec![
        Step::SseHead,
        Step::Chunk(FIRST.to_vec()),
        Step::WaitFor(gate),
        Step::Chunk(SECOND.to_vec()),
        Step::EndChunks,
    ])
}

/// An engine whose `i`-th connection runs [`gated_stream`] on `gates[i]`.
///
/// A connection past the gates never opens.
pub fn streaming_engine(gates: &[Arc<Notify>]) -> Mock {
    let gates = gates.to_vec();
    Mock::start(move |idx| gated_stream(gates.get(idx).cloned().unwrap_or_default()))
}

/// Sends a streaming request for `model` on a new connection, leaving the response unread.
///
/// # Errors
/// The connection or the send failed.
pub async fn send_stream(proxy: &ProxyHandle, model: &str) -> TestResult<RawClient> {
    let body = format!(r#"{{"model":"{model}","stream":true}}"#);
    let request = RawClient::request(
        "POST",
        "/v1/chat/completions",
        &[("host", "p"), ("content-type", "application/json")],
        Some(body.as_bytes()),
    );
    Ok(client_sending(proxy, &request).await?)
}

/// Reads the head and the first event of a stream that a gated engine holds open.
///
/// # Errors
/// A read failed, or the stream ended before the whole first event.
///
/// # Panics
/// The status is not `200`, or the first event is not [`FIRST`].
pub async fn started(client: &mut RawClient) -> TestResult {
    let head = client.read_head().await?;
    assert_eq!(head.status, 200);
    let mut seen = Vec::new();
    while seen.len() < FIRST.len() {
        let chunk = client.read_chunk().await?.ok_or("the stream ended early")?;
        seen.extend_from_slice(&chunk);
    }
    assert_eq!(seen, FIRST);
    Ok(())
}

/// Reads what is left of a stream whose gate was opened.
///
/// # Errors
/// A read failed, or the stream ended without its terminating chunk.
///
/// # Panics
/// The rest is not [`SECOND`].
pub async fn finished(client: &mut RawClient) -> TestResult {
    let rest = read_all_chunks(client).await?;
    assert_eq!(rest, SECOND, "the rest of the stream, up to its own end");
    Ok(())
}
