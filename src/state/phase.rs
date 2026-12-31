//! The phase of a proxy's life and the per-request listener of its forced stop.
//!
//! [`PhaseCell`] publishes the current [`Phase`], which only [`Shared`] advances. [`Stop`] is one
//! request's view of the last phase, polled together with that request's own work.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::task::{Context, Poll};

#[cfg(doc)]
use tokio::sync::Notify;
use tokio::sync::futures::OwnedNotified;

use super::Shared;

/// The steps of a proxy's life, in the only order it moves through them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Phase {
    /// Accepting and serving; `/readyz` answers `200`.
    Serving = 0,
    /// No new connection; the open ones finish within `timeouts.drain`.
    Draining = 1,
    /// The drain window is over: every request still holding a [`Stop`] ends now.
    Stopping = 2,
}

/// The current [`Phase`], shared by the server, the admin listener and every [`Stop`].
#[derive(Debug, Default)]
pub(crate) struct PhaseCell(AtomicU8);

impl PhaseCell {
    /// The phase now.
    ///
    /// `Acquire` pairs with the `Release` of [`PhaseCell::advance`]: a reader that sees a phase
    /// also sees everything the server did before it moved to that phase.
    pub(crate) fn get(&self) -> Phase {
        match self.0.load(Ordering::Acquire) {
            0 => Phase::Serving,
            1 => Phase::Draining,
            _ => Phase::Stopping,
        }
    }

    /// Moves to `to` unless the phase is already past it.
    pub(super) fn advance(&self, to: Phase) {
        self.0.fetch_max(to as u8, Ordering::Release);
    }
}

/// One request's view of the forced stop, held from admission to the end of its response.
///
/// Polling it costs one atomic load: the listener on the shared [`Notify`] is polled once, to
/// register the task's waker, and never again, so a stream takes no lock per chunk. The
/// listener's mutex is taken only by that first poll and by the drop of a registered listener.
#[derive(Debug)]
pub(crate) struct Stop {
    phase: Arc<PhaseCell>,
    listener: Pin<Box<OwnedNotified>>,
    state: Listening,
}

/// How far a [`Stop`] has got with its listener.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Listening {
    /// Not polled yet: no waker is registered.
    Unregistered,
    /// The waker of the first poll will be woken by the announcement.
    Registered,
    /// The stop was seen; it stays seen.
    Stopped,
}

impl Stop {
    /// A listener for the forced stop of `shared`, already stopped if it was announced.
    ///
    /// The listener is created before the phase is read. An announcement made after its creation
    /// wakes it; one made before has written `Stopping`, which the read then sees. No order of the
    /// two misses the stop.
    pub(crate) fn new(shared: &Shared) -> Self {
        let listener = Box::pin(Arc::clone(&shared.stop).notified_owned());
        let state = if shared.phase.get() == Phase::Stopping {
            Listening::Stopped
        } else {
            Listening::Unregistered
        };
        Self {
            phase: Arc::clone(&shared.phase),
            listener,
            state,
        }
    }

    /// `Ready` once the forced stop is announced, and from then on.
    ///
    /// The first poll that does not see the stop registers the waker of `cx`, which the
    /// announcement wakes; a request is polled by one task for its whole life, so later polls only
    /// read the phase.
    pub(crate) fn poll_stopped(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.state == Listening::Stopped {
            return Poll::Ready(());
        }
        if self.phase.get() == Phase::Stopping {
            self.state = Listening::Stopped;
            return Poll::Ready(());
        }
        if self.state == Listening::Unregistered {
            // Only the announcement wakes this `Notify`, so a ready listener is the stop even if
            // the load above ran just before the phase was written.
            if self.listener.as_mut().poll(cx).is_ready() {
                self.state = Listening::Stopped;
                return Poll::Ready(());
            }
            self.state = Listening::Registered;
        }
        Poll::Pending
    }
}
