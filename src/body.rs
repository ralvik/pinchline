//! Buffering of a request body under its limit and the global budget.
//!
//! The accumulator guarantees that its length and its capacity never exceed the limit, and that
//! the reservation it holds always equals its capacity, never its length. Capacity grows by powers
//! of two clamped at the limit, charged to the budget in one step before anything is allocated.
//! A growth that copies more than [`GROWTH_PIECE`] bytes waits for a body permit and copies a piece
//! at a time with a yield between pieces, so no copy runs long between two `await` points.

use bytes::{Bytes, BytesMut};
use http_body_util::BodyExt as _;
use hyper::body::Incoming;
use tokio::sync::Semaphore;

use crate::metrics::Outcome;
use crate::reply;
use crate::state::{BodyBudget, BodyReservation};

/// Why the request body could not be buffered.
///
/// The texts are fixed and carry no request data.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum Error {
    /// More bytes than `max_body_bytes` arrived.
    #[error("request body larger than the limit")]
    TooLarge,
    /// The global budget could not cover the growth of the buffer.
    #[error("request body budget exhausted")]
    BudgetExhausted,
    /// The client went away before the body was complete.
    #[error("client went away before the body was complete")]
    Ended,
    /// The body is complete on the wire but its framing is invalid.
    #[error("request body framing is invalid")]
    Malformed,
}

impl Error {
    /// The client reply and recorded outcome for this failure.
    #[must_use]
    pub(crate) fn rejection(self) -> (reply::Error, Outcome) {
        match self {
            Self::TooLarge => (reply::Error::RequestTooLarge, Outcome::Rejected),
            Self::BudgetExhausted => (reply::Error::BodyBudgetExhausted, Outcome::ShedBodyBudget),
            Self::Ended => (reply::Error::InvalidBody, Outcome::ClientAborted),
            Self::Malformed => (reply::Error::InvalidBody, Outcome::Rejected),
        }
    }
}

/// Only invalid framing is `Malformed`; every other failure means the client went away.
///
/// hyper's h1 body decoder wraps its failures in a `Body` error whose source is an I/O error
/// (`proto/h1/decode.rs`). It uses exactly three kinds. `InvalidData` and `InvalidInput` are
/// framing the client got wrong: a non-hex or missing chunk size, a bad chunk terminator, a
/// size overflow, an extension with a bare newline or over the limit, malformed or oversized
/// trailers. `UnexpectedEof` is a truncated body. A socket failure while reading it
/// (`ConnectionReset`, `BrokenPipe`, ...) passes through unchanged. So either framing kind
/// anywhere in the chain, or a non-I/O parse error, is `Malformed`, and the rest is `Ended`.
impl From<hyper::Error> for Error {
    fn from(error: hyper::Error) -> Self {
        let mut malformed = error.is_parse();
        let mut source = std::error::Error::source(&error);
        while let Some(cause) = source {
            if let Some(io) = cause.downcast_ref::<std::io::Error>() {
                malformed |= matches!(
                    io.kind(),
                    std::io::ErrorKind::InvalidData | std::io::ErrorKind::InvalidInput
                );
            }
            source = cause.source();
        }
        if malformed {
            Self::Malformed
        } else {
            Self::Ended
        }
    }
}

/// The most a growth copies between two yield points.
///
/// A piece costs about 20 us (measured with `mimalloc` on the development machine, natively and
/// in a Linux container), which leaves room for slower servers under the 100 us budget between
/// two `await` points, whatever `max_body_bytes` is.
const GROWTH_PIECE: usize = 1 << 20;

/// Request-body accumulator whose length and capacity never exceed `limit`.
struct BodyBuf {
    buf: BytesMut,
    limit: usize,
}

impl std::fmt::Debug for BodyBuf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never print buffered request bytes (prompts or PII).
        f.debug_struct("BodyBuf")
            .field("len", &self.buf.len())
            .field("capacity", &self.buf.capacity())
            .field("limit", &self.limit)
            .finish()
    }
}

impl BodyBuf {
    fn new(limit: u64) -> Self {
        Self {
            buf: BytesMut::new(),
            // Config limits are `u64` while `BytesMut` capacities are `usize`; clamping on 32-bit
            // targets avoids a panic and never tightens a reachable bound.
            limit: usize::try_from(limit).unwrap_or(usize::MAX),
        }
    }

    /// Appends `data`, growing from what has arrived and never from a declared length.
    ///
    /// When the bytes no longer fit, the capacity becomes the next power of two that holds
    /// them, clamped at `limit`, and the whole increment is reserved from the budget in one
    /// step before anything is allocated or awaited. There is no smaller step to fall back on: a
    /// buffer grown to the exact size is full again at the next chunk, so every later chunk
    /// would copy the whole body.
    ///
    /// A growth that copies at most [`GROWTH_PIECE`] bytes finishes in this call without an
    /// `await`. A longer one waits for a body permit, copies a piece at a time with a yield
    /// between pieces, and swaps the buffers as its last step; dropping the
    /// future halfway frees any new buffer, the permit and the pending budget increment, leaving
    /// the old buffer and its matching reservation as they were.
    ///
    /// Fails without changing the buffer or the reservation if it would hold more than `limit`
    /// bytes ([`Error::TooLarge`]), or if the budget cannot cover the growth step
    /// ([`Error::BudgetExhausted`]), even when the bytes received would fit exactly.
    async fn push(
        &mut self,
        data: &[u8],
        reservation: &mut BodyReservation,
        permits: &Semaphore,
    ) -> Result<(), Error> {
        // Checked before extending, so the buffer never holds more than `limit`.
        if data.len() > self.limit.saturating_sub(self.len()) {
            return Err(Error::TooLarge);
        }
        let needed = self.len() + data.len();
        if needed > self.capacity() {
            // `BytesMut::reserve` grows a `Vec` amortised, so it can overshoot `limit`; a fresh
            // buffer of the exact size cannot. Powers of two keep the copies amortised O(n) and
            // the charge under twice what has arrived. `needed <= limit` here, so the clamp
            // never cuts below it.
            let target = needed
                .checked_next_power_of_two()
                .unwrap_or(self.limit)
                .min(self.limit);
            let extra = u64::try_from(target - self.capacity()).unwrap_or(u64::MAX);
            let Some(pending) = reservation.try_grow_guarded(extra) else {
                return Err(Error::BudgetExhausted);
            };
            self.grow_to(target, permits).await;
            pending.commit();
        }
        self.buf.extend_from_slice(data);
        Ok(())
    }

    /// Replaces the buffer by one of capacity `target` holding the same bytes.
    ///
    /// Needs `len() <= target <= limit`, which `push` guarantees. The old buffer is left
    /// untouched until the copy is complete, so a future dropped halfway never exposes a
    /// half-copied one.
    async fn grow_to(&mut self, target: usize, permits: &Semaphore) {
        if self.buf.len() <= GROWTH_PIECE {
            let mut grown = BytesMut::with_capacity(target);
            grown.extend_from_slice(&self.buf);
            self.buf = grown;
            return;
        }
        // Held from here until the swap is done: it bounds the memory that escapes the budget
        // while both buffers exist. The wait is spent holding the reservation, and before
        // the new buffer exists, so a waiting request owns nothing it has to allocate first.
        let _permit = permits
            .acquire()
            .await
            .expect("the body permits are never closed");
        let mut grown = BytesMut::with_capacity(target);
        let mut pieces = self.buf.chunks(GROWTH_PIECE).peekable();
        while let Some(piece) = pieces.next() {
            grown.extend_from_slice(piece);
            if pieces.peek().is_some() {
                tokio::task::yield_now().await;
            }
        }
        self.buf = grown;
    }

    fn capacity(&self) -> usize {
        self.buf.capacity()
    }

    fn len(&self) -> usize {
        self.buf.len()
    }

    fn freeze(self) -> Bytes {
        self.buf.freeze()
    }
}

/// Buffers the whole request body, at most `limit` bytes, charging `budget` as it grows.
///
/// The buffer grows from what has arrived, never from a declared length. The reservation
/// leaves together with the bytes it pays for.
pub(crate) async fn read(
    mut body: Incoming,
    limit: u64,
    budget: &BodyBudget,
    permits: &Semaphore,
) -> Result<(Bytes, BodyReservation), Error> {
    // Zero bytes always fit, so this only fails if the budget cannot even be touched.
    let mut reservation = budget.try_reserve(0).ok_or(Error::BudgetExhausted)?;
    let mut buf = BodyBuf::new(limit);
    while let Some(frame) = body.frame().await {
        // Request trailers are dropped: the upstream request is re-framed with `Content-Length`.
        let Ok(data) = frame?.into_data() else {
            continue;
        };
        buf.push(&data, &mut reservation, permits).await?;
    }
    Ok((buf.freeze(), reservation))
}

#[cfg(test)]
mod tests;
