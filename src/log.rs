//! The log writer: a bounded buffer of lines and the one thread that writes them to stdout.
//!
//! A write to a stdout that nobody reads blocks as soon as the pipe is full. [`Log`] keeps that
//! wait away from the threads that serve: they copy each line into the buffer, or drop it when
//! the buffer is full, and only the writer thread waits for stdout. The lock is held to copy a
//! line or to take the buffer, never during a write.
//!
//! The lines still in the buffer die with the process, so an exit calls [`Log::flush`] first.

use std::fmt;
use std::fs::File;
use std::io::{self, Write as _};
use std::os::fd::AsFd;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::{self, ThreadId};
use std::time::Duration;

use tracing_subscriber::fmt::MakeWriter;

use crate::metrics::Counter;

/// Bytes that may wait to be written, the batch being written included.
///
/// About 17,000 lines of 500 bytes: the lines of 10,000 streams cut together fit even if stdout
/// takes nothing meanwhile.
const CAPACITY: usize = 8 << 20;

/// How long an exit waits for the lines it leaves behind.
///
/// A stdout that is being read takes a full buffer in milliseconds, so only a blocked one uses
/// the whole wait. Every exit pays it then: together with the 1 s that the server gives the
/// responses cut by the drain, it has to fit in the 2 s after `timeouts.drain` that operators
/// leave before they kill the process.
const EXIT_WAIT: Duration = Duration::from_millis(500);

/// The writer of the log subscriber, which never makes a caller wait for stdout.
///
/// Each `write` is taken as one whole line and always succeeds, even when the line is dropped: a
/// caller could do nothing about it. Clones share one buffer and one writer thread, which lives
/// as long as the process.
#[derive(Clone)]
pub struct Log {
    shared: Arc<Shared>,
    /// The writer thread, which must never wait for itself.
    writer: ThreadId,
}

#[derive(Default)]
struct Shared {
    queue: Mutex<Queue>,
    /// Wakes the writer: the buffer has its first line.
    filled: Condvar,
    /// Wakes the flushes: a batch has left the queue, or the writer has ended.
    written: Condvar,
    capacity: usize,
    dropped: Counter,
}

/// The lines waiting for the writer, and how far it has got.
///
/// `queued` and `written` count bytes since the start. Their difference is what the capacity
/// bounds, and a flush waits for `written` to reach the `queued` it found.
#[derive(Default)]
struct Queue {
    /// Has room for the whole capacity from the start.
    ///
    /// Growing it would copy every queued line while the senders wait for the lock.
    lines: Vec<u8>,
    queued: u64,
    written: u64,
    /// The writer has ended, so nothing will ever be written again.
    ended: bool,
}

impl Log {
    /// Starts the writer thread on a duplicate of stdout.
    ///
    /// `dropped` counts the lines that found the buffer full. Those lost to a failed write, or
    /// logged after the writer has ended, are not counted.
    ///
    /// # Errors
    ///
    /// Returns the OS error if stdout cannot be duplicated or the thread cannot be started.
    pub fn to_stdout(dropped: Counter) -> io::Result<Self> {
        // A descriptor of its own: a blocked write through `std::io::Stdout` would hold that
        // type's lock and hang whoever prints before the exit.
        let stdout = File::from(io::stdout().as_fd().try_clone_to_owned()?);
        Self::spawn(stdout, CAPACITY, dropped)
    }

    fn spawn(
        sink: impl io::Write + Send + 'static,
        capacity: usize,
        dropped: Counter,
    ) -> io::Result<Self> {
        let shared = Arc::new(Shared {
            queue: Mutex::new(Queue {
                lines: Vec::with_capacity(capacity),
                ..Queue::default()
            }),
            capacity,
            dropped,
            ..Shared::default()
        });
        let for_writer = Arc::clone(&shared);
        let writer = thread::Builder::new()
            .name("log-writer".to_owned())
            .spawn(move || for_writer.write_batches(sink))?;
        Ok(Self {
            shared,
            writer: writer.thread().id(),
        })
    }

    /// Waits, for at most half a second, until the lines logged so far are written.
    ///
    /// For use just before the process exits. It ends with the batch that holds the last of those
    /// lines, so other threads that keep logging cannot hold it up. It returns at once when there
    /// is nobody to wait for: the writer has ended, or this is the writer's own thread, on which
    /// the panic hook runs if the writer panics.
    pub fn flush(&self) {
        self.flush_within(EXIT_WAIT);
    }

    fn flush_within(&self, limit: Duration) {
        if thread::current().id() == self.writer {
            return;
        }
        let queue = self.shared.lock();
        let target = queue.queued;
        // One call for the whole wait: it measures `limit` from its own start, so the wake-up of
        // each batch does not start it again.
        let _ = self
            .shared
            .written
            .wait_timeout_while(queue, limit, |queue| !queue.ended && queue.written < target)
            .unwrap_or_else(PoisonError::into_inner);
    }
}

impl fmt::Debug for Log {
    // By hand, to keep the queued lines out of it.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Log")
            .field("writer", &self.writer)
            .field("capacity", &self.shared.capacity)
            .finish_non_exhaustive()
    }
}

impl<'a> MakeWriter<'a> for Log {
    type Writer = &'a Self;

    fn make_writer(&'a self) -> Self::Writer {
        self
    }
}

impl io::Write for &Log {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.shared.push(buf);
        Ok(buf.len())
    }

    /// Does nothing: only [`Log::flush`] waits for the writer.
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Shared {
    /// Locks the queue, poisoned or not.
    ///
    /// The panic hook logs and flushes, so a panic in here would abort the process. For the same
    /// reason nothing may panic while the lock is held: the hook would wait for its own thread.
    fn lock(&self) -> MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Queues `line`, or drops all of it if it does not fit.
    fn push(&self, line: &[u8]) {
        let size = byte_count(line.len());
        let mut queue = self.lock();
        if queue.ended {
            return;
        }
        let waiting = queue.queued.saturating_sub(queue.written);
        if size > byte_count(self.capacity).saturating_sub(waiting) {
            drop(queue);
            self.dropped.inc();
            return;
        }
        // The writer sleeps only on an empty buffer, so the lines after the first need no wake-up.
        let first = queue.lines.is_empty();
        queue.lines.extend_from_slice(line);
        queue.queued = queue.queued.saturating_add(size);
        drop(queue);
        if first {
            self.filled.notify_one();
        }
    }

    /// The writer thread: writes everything queued in one go, and again for as long as it runs.
    fn write_batches(&self, sink: impl io::Write) {
        let mut sink = LineSink {
            sink,
            mid_line: false,
        };
        // Dropped on unwind too: without it a panic of `sink` would leave every flush waiting for
        // its whole bound.
        let _ended = EndOnDrop(self);
        // The second of the two buffers: the senders fill one while the other is written, and they
        // change places for the next batch. Both have room for the whole capacity from the start,
        // so no batch allocates and no line makes a buffer grow under the lock.
        let mut batch = Vec::with_capacity(self.capacity);
        loop {
            let mut queue = self
                .filled
                .wait_while(self.lock(), |queue| queue.lines.is_empty())
                .unwrap_or_else(PoisonError::into_inner);
            std::mem::swap(&mut queue.lines, &mut batch);
            drop(queue);
            // The batch says how far this write gets: by its end `queued` counts later lines too.
            let size = byte_count(batch.len());
            // An error loses the rest of the batch and nothing else: there is nowhere to report it,
            // and the next write may work.
            let _ = sink.write_batch(&batch);
            // Emptied here, off the lock: the next swap hands it to the senders.
            batch.clear();
            let mut queue = self.lock();
            queue.written = queue.written.saturating_add(size);
            drop(queue);
            self.written.notify_all();
        }
    }
}

/// The sink of the writer, which keeps a line cut short by an error apart from the next batch.
struct LineSink<W> {
    sink: W,
    /// The last byte the sink took was not the end of a line.
    mid_line: bool,
}

impl<W: io::Write> LineSink<W> {
    fn write_batch(&mut self, batch: &[u8]) -> io::Result<()> {
        if self.mid_line {
            // If this fails too, the batch is given up: its first line would continue the cut one,
            // and neither could be read.
            self.write_all(b"\n")?;
        }
        self.write_all(batch)
    }
}

impl<W: io::Write> io::Write for LineSink<W> {
    // Seen here because `write_all` does not say how much was taken before an error.
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let taken = self.sink.write(buf)?;
        if let Some(&last) = buf[..taken].last() {
            self.mid_line = last != b'\n';
        }
        Ok(taken)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.sink.flush()
    }
}

/// Tells the flushes and the senders that the writer is gone.
struct EndOnDrop<'a>(&'a Shared);

impl Drop for EndOnDrop<'_> {
    fn drop(&mut self) {
        self.0.lock().ended = true;
        self.0.written.notify_all();
    }
}

/// `len` as a count of bytes, lossless on every platform with pointers of up to 64 bits.
fn byte_count(len: usize) -> u64 {
    u64::try_from(len).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests;
