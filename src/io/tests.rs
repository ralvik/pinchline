//! Unit tests for peer-closed write and shutdown error deferral.

use std::collections::VecDeque;
use std::io::{self, ErrorKind, IoSlice};
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::AsyncWrite;

use super::{Written, shutdown_deferred, write_deferred};
use crate::test_support::WakeCount;

#[derive(Default)]
struct ScriptedWriter {
    writes: VecDeque<Poll<io::Result<usize>>>,
    shutdowns: VecDeque<Poll<io::Result<()>>>,
    write_calls: usize,
    writev_calls: usize,
    shutdown_calls: usize,
}

impl ScriptedWriter {
    fn with_writes(outcomes: impl IntoIterator<Item = Poll<io::Result<usize>>>) -> Self {
        Self {
            writes: outcomes.into_iter().collect(),
            ..Self::default()
        }
    }

    fn with_shutdowns(outcomes: impl IntoIterator<Item = Poll<io::Result<()>>>) -> Self {
        Self {
            shutdowns: outcomes.into_iter().collect(),
            ..Self::default()
        }
    }
}

impl AsyncWrite for ScriptedWriter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let _ = (cx, buf);
        self.write_calls += 1;
        self.writes
            .pop_front()
            .expect("unexpected poll_write after scripted outcomes were exhausted")
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let _ = (cx, bufs);
        self.writev_calls += 1;
        self.writes
            .pop_front()
            .expect("unexpected poll_write_vectored after scripted outcomes were exhausted")
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let _ = cx;
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let _ = cx;
        self.shutdown_calls += 1;
        self.shutdowns
            .pop_front()
            .expect("unexpected poll_shutdown after scripted outcomes were exhausted")
    }
}

fn write_err(kind: ErrorKind) -> Poll<io::Result<usize>> {
    Poll::Ready(Err(io::Error::from(kind)))
}

fn shutdown_err(kind: ErrorKind) -> Poll<io::Result<()>> {
    Poll::Ready(Err(io::Error::from(kind)))
}

fn poll_plain(
    writer: &mut ScriptedWriter,
    write_failed: &mut bool,
    cx: &mut Context<'_>,
    buf: &[u8],
) -> Poll<io::Result<Written>> {
    write_deferred(write_failed, cx, |cx| {
        Pin::new(&mut *writer).poll_write(cx, buf)
    })
}

fn poll_vectored(
    writer: &mut ScriptedWriter,
    write_failed: &mut bool,
    cx: &mut Context<'_>,
    bufs: &[IoSlice<'_>],
) -> Poll<io::Result<Written>> {
    write_deferred(write_failed, cx, |cx| {
        Pin::new(&mut *writer).poll_write_vectored(cx, bufs)
    })
}

fn poll_shutdown_with(
    writer: &mut ScriptedWriter,
    write_failed: &mut bool,
    cx: &mut Context<'_>,
) -> Poll<io::Result<()>> {
    shutdown_deferred(write_failed, cx, |cx| {
        Pin::new(&mut *writer).poll_shutdown(cx)
    })
}

#[test]
fn write_deferred_retries_interrupted_until_ready() {
    let mut writer = ScriptedWriter::with_writes([
        write_err(ErrorKind::Interrupted),
        write_err(ErrorKind::Interrupted),
        Poll::Ready(Ok(3)),
    ]);
    let mut write_failed = false;
    let (tally, waker) = WakeCount::waker();
    let mut cx = Context::from_waker(&waker);

    let poll = poll_plain(&mut writer, &mut write_failed, &mut cx, b"hello");

    let Poll::Ready(Ok(written)) = poll else {
        panic!("expected Bytes(3) after Interrupted retries, got {poll:?}");
    };
    assert_eq!(written, Written::Bytes(3));
    assert!(!write_failed);
    assert_eq!(tally.get(), 0);
    assert_eq!(writer.write_calls, 3);
}

#[test]
fn write_deferred_returns_pending_after_interrupted() {
    let mut writer =
        ScriptedWriter::with_writes([write_err(ErrorKind::Interrupted), Poll::Pending]);
    let mut write_failed = false;
    let (tally, waker) = WakeCount::waker();
    let mut cx = Context::from_waker(&waker);

    assert!(poll_plain(&mut writer, &mut write_failed, &mut cx, b"hi").is_pending());
    assert!(!write_failed);
    assert_eq!(tally.get(), 0);
    assert_eq!(writer.write_calls, 2);
}

#[test]
fn write_deferred_propagates_local_errors_without_latching() {
    for kind in [ErrorKind::Other, ErrorKind::NotConnected] {
        let mut writer =
            ScriptedWriter::with_writes([write_err(ErrorKind::Interrupted), write_err(kind)]);
        let mut write_failed = false;
        let (tally, waker) = WakeCount::waker();
        let mut cx = Context::from_waker(&waker);

        let poll = poll_plain(&mut writer, &mut write_failed, &mut cx, b"hi");

        let Poll::Ready(Err(error)) = poll else {
            panic!("expected {kind:?} to propagate from write_deferred, got {poll:?}");
        };
        assert_eq!(error.kind(), kind);
        assert!(!write_failed, "{kind:?} must not latch write_failed");
        assert_eq!(tally.get(), 0);
        assert_eq!(writer.write_calls, 2);
    }
}

#[test]
fn write_deferred_defers_peer_closed_errors_and_wakes_once() {
    for kind in [
        ErrorKind::BrokenPipe,
        ErrorKind::ConnectionReset,
        ErrorKind::ConnectionAborted,
    ] {
        let mut writer =
            ScriptedWriter::with_writes([write_err(ErrorKind::Interrupted), write_err(kind)]);
        let mut write_failed = false;
        let (tally, waker) = WakeCount::waker();
        let mut cx = Context::from_waker(&waker);

        let poll = poll_plain(&mut writer, &mut write_failed, &mut cx, b"hello");

        let Poll::Ready(Ok(written)) = poll else {
            panic!("{kind:?}: expected a discarded write, got {poll:?}");
        };
        assert_eq!(written, Written::Discarded);
        assert!(write_failed, "{kind:?}: must latch write_failed");
        assert_eq!(tally.get(), 1, "{kind:?}: must wake once on transition");
        assert_eq!(writer.write_calls, 2);
    }
}

#[test]
fn write_deferred_suppresses_inner_calls_once_latched() {
    let slices = [IoSlice::new(b"ab"), IoSlice::new(b"cdef")];
    let mut writer = ScriptedWriter::default();
    let mut write_failed = true;
    let (tally, waker) = WakeCount::waker();
    let mut cx = Context::from_waker(&waker);

    let poll = poll_plain(&mut writer, &mut write_failed, &mut cx, b"next");
    let Poll::Ready(Ok(plain)) = poll else {
        panic!("expected a discarded latched plain write, got {poll:?}");
    };
    let poll = poll_vectored(&mut writer, &mut write_failed, &mut cx, &slices);
    let Poll::Ready(Ok(vectored)) = poll else {
        panic!("expected a discarded latched vectored write, got {poll:?}");
    };
    let poll = poll_shutdown_with(&mut writer, &mut write_failed, &mut cx);
    let Poll::Ready(Ok(())) = poll else {
        panic!("expected latched shutdown Ok(()), got {poll:?}");
    };

    assert_eq!(plain, Written::Discarded);
    assert_eq!(vectored, Written::Discarded);
    assert_eq!(tally.get(), 0, "latched path must never wake again");
    assert_eq!(writer.write_calls, 0);
    assert_eq!(writer.writev_calls, 0);
    assert_eq!(writer.shutdown_calls, 0);
}

#[test]
fn write_deferred_vectored_defers_peer_closed_error_and_wakes_once() {
    let slices = [IoSlice::new(b"ab"), IoSlice::new(b"cdef")];
    let mut writer = ScriptedWriter::with_writes([
        write_err(ErrorKind::Interrupted),
        write_err(ErrorKind::BrokenPipe),
    ]);
    let mut write_failed = false;
    let (tally, waker) = WakeCount::waker();
    let mut cx = Context::from_waker(&waker);

    let poll = poll_vectored(&mut writer, &mut write_failed, &mut cx, &slices);

    let Poll::Ready(Ok(written)) = poll else {
        panic!("expected a discarded vectored write, got {poll:?}");
    };
    assert_eq!(written, Written::Discarded);
    assert!(write_failed);
    assert_eq!(tally.get(), 1);
    assert_eq!(writer.writev_calls, 2);
}

#[test]
fn shutdown_deferred_defers_peer_closed_and_not_connected_without_waking() {
    for kind in [
        ErrorKind::NotConnected,
        ErrorKind::BrokenPipe,
        ErrorKind::ConnectionReset,
        ErrorKind::ConnectionAborted,
    ] {
        let mut writer = ScriptedWriter::with_shutdowns([shutdown_err(kind)]);
        let mut write_failed = false;
        let (tally, waker) = WakeCount::waker();
        let mut cx = Context::from_waker(&waker);

        let poll = poll_shutdown_with(&mut writer, &mut write_failed, &mut cx);

        let Poll::Ready(Ok(())) = poll else {
            panic!("{kind:?}: expected deferred shutdown Ok(()), got {poll:?}");
        };
        assert!(write_failed, "{kind:?}: shutdown deferral latches flag");
        assert_eq!(tally.get(), 0, "{kind:?}: shutdown must never self-wake");
        assert_eq!(writer.shutdown_calls, 1);
    }
}

#[test]
fn shutdown_deferred_propagates_local_error_without_latching() {
    let mut writer = ScriptedWriter::with_shutdowns([shutdown_err(ErrorKind::Other)]);
    let mut write_failed = false;
    let (tally, waker) = WakeCount::waker();
    let mut cx = Context::from_waker(&waker);

    let poll = poll_shutdown_with(&mut writer, &mut write_failed, &mut cx);
    let Poll::Ready(Err(error)) = poll else {
        panic!("expected Other to propagate from shutdown_deferred, got {poll:?}");
    };
    assert_eq!(error.kind(), ErrorKind::Other);
    assert!(!write_failed);
    assert_eq!(tally.get(), 0);
    assert_eq!(writer.shutdown_calls, 1);
}

#[test]
fn shutdown_deferred_propagates_pending_without_latching() {
    let mut writer = ScriptedWriter::with_shutdowns([Poll::Pending]);
    let mut write_failed = false;
    let (tally, waker) = WakeCount::waker();
    let mut cx = Context::from_waker(&waker);

    assert!(poll_shutdown_with(&mut writer, &mut write_failed, &mut cx).is_pending());
    assert!(!write_failed);
    assert_eq!(tally.get(), 0);
    assert_eq!(writer.shutdown_calls, 1);
}

#[test]
fn shutdown_deferred_propagates_ok_without_latching() {
    let mut writer = ScriptedWriter::with_shutdowns([Poll::Ready(Ok(()))]);
    let mut write_failed = false;
    let (tally, waker) = WakeCount::waker();
    let mut cx = Context::from_waker(&waker);

    let poll = poll_shutdown_with(&mut writer, &mut write_failed, &mut cx);
    assert!(matches!(poll, Poll::Ready(Ok(()))));
    assert!(!write_failed);
    assert_eq!(tally.get(), 0);
    assert_eq!(writer.shutdown_calls, 1);
}
