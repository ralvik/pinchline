//! The log writer: what reaches the sink, what is dropped, and how long an exit waits for it.
//!
//! The sinks are stand-ins the tests hold, break or watch. Time is real, because the writer is a
//! thread of its own, and every call that could block runs under [`OUTER`], so that a wrong writer
//! fails a test instead of hanging it. A short bound only tells "at once" from "waited".

mod exits;

use std::io::{self, Write as _};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use tracing_subscriber::fmt::MakeWriter;

use super::Log;
use crate::metrics::Counter;
use crate::test_support::TestResult;

/// Tells "never" from "late".
const OUTER: Duration = Duration::from_secs(30);

/// A flush bound that no test may run into.
const LONG: Duration = Duration::from_secs(5);

/// A flush given [`LONG`] that ends within this did not wait for its bound.
const AT_ONCE: Duration = Duration::from_secs(1);

/// The wait [`Log::flush`] is allowed before an exit.
const EXIT_WAIT: Duration = Duration::from_millis(500);

/// How long "it has not returned" is observed.
const ABSENCE: Duration = Duration::from_millis(200);

/// A capacity that no test without drops comes close to.
const ROOMY: usize = 8 << 20;

/// What a [`Recorder`] has seen.
#[derive(Default)]
struct Recorded {
    writes: Vec<Vec<u8>>,
    entered: usize,
    held: bool,
}

/// A sink that keeps every write, and can hold each one until the test lets it go.
#[derive(Clone, Default)]
struct Recorder {
    state: Arc<(Mutex<Recorded>, Condvar)>,
}

impl Recorder {
    fn held() -> Self {
        let recorder = Self::default();
        recorder.lock().held = true;
        recorder
    }

    fn lock(&self) -> MutexGuard<'_, Recorded> {
        self.state.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn release(&self) {
        self.lock().held = false;
        self.state.1.notify_all();
    }

    fn wait_until(&self, what: &str, reached: impl Fn(&Recorded) -> bool) {
        let (_recorded, waited) = self
            .state
            .1
            .wait_timeout_while(self.lock(), OUTER, |recorded| !reached(recorded))
            .unwrap_or_else(PoisonError::into_inner);
        assert!(!waited.timed_out(), "{what}: not within {OUTER:?}");
    }

    fn wait_entered(&self) {
        self.wait_until("the writer did not reach the sink", |recorded| {
            recorded.entered > 0
        });
    }

    fn writes(&self) -> Vec<Vec<u8>> {
        self.lock().writes.clone()
    }

    fn bytes(&self) -> Vec<u8> {
        self.lock().writes.concat()
    }

    fn take(&self) -> Vec<u8> {
        std::mem::take(&mut self.lock().writes).concat()
    }
}

impl io::Write for Recorder {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut recorded = self.lock();
        recorded.entered += 1;
        self.state.1.notify_all();
        let mut recorded = self
            .state
            .1
            .wait_while(recorded, |recorded| recorded.held)
            .unwrap_or_else(PoisonError::into_inner);
        recorded.writes.push(buf.to_vec());
        self.state.1.notify_all();
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Hands one line to the log the way the subscriber does.
fn send(log: &Log, line: &[u8]) {
    let mut writer = log.make_writer();
    let taken = writer.write(line).expect("the log takes every line");
    assert_eq!(
        taken,
        line.len(),
        "one write takes the whole line, dropped or not"
    );
}

/// Runs `act` on a thread of its own and fails the test if it does not end.
fn bounded<T: Send + 'static>(what: &str, act: impl FnOnce() -> T + Send + 'static) -> T {
    let (done, result) = mpsc::sync_channel(1);
    thread::spawn(move || {
        // Nobody listens any more once the test has given up.
        let _ = done.send(act());
    });
    result
        .recv_timeout(OUTER)
        .unwrap_or_else(|error| panic!("{what}: {error}"))
}

fn send_all(log: &Log, lines: &[String]) {
    let (log, lines) = (log.clone(), lines.to_vec());
    bounded("sending", move || {
        for line in &lines {
            send(&log, line.as_bytes());
        }
    });
}

/// How long `flush_within(limit)` took.
fn flush_time(log: &Log, limit: Duration) -> Duration {
    let log = log.clone();
    bounded("flush_within", move || {
        let asked = Instant::now();
        log.flush_within(limit);
        asked.elapsed()
    })
}

/// The bytes the buffer can hold without growing.
fn room(log: &Log) -> usize {
    let log = log.clone();
    bounded("locking the queue", move || {
        log.shared.lock().lines.capacity()
    })
}

/// Starts a flush on a thread of its own, which reports what the sink had when it returned.
fn flush_aside(log: &Log, sink: &Recorder, limit: Duration) -> mpsc::Receiver<Vec<u8>> {
    let (done, flushed) = mpsc::sync_channel(1);
    let (log, sink) = (log.clone(), sink.clone());
    thread::spawn(move || {
        log.flush_within(limit);
        let _ = done.send(sink.bytes());
    });
    flushed
}

#[test]
fn lines_are_written_whole_and_in_order_and_flush_waits_for_them() -> TestResult {
    let sink = Recorder::held();
    let dropped = Counter::new();
    let log = Log::spawn(sink.clone(), ROOMY, dropped.clone())?;
    let lines: Vec<String> = (0..1000)
        .map(|n| format!("line {n} {}\n", "x".repeat(n % 50)))
        .collect();
    send_all(&log, &lines);

    let flushed = flush_aside(&log, &sink, LONG);
    assert!(
        flushed.recv_timeout(ABSENCE).is_err(),
        "flush returned while the lines were not written"
    );
    let released = Instant::now();
    sink.release();
    let written = flushed.recv_timeout(OUTER)?;
    assert!(
        released.elapsed() < AT_ONCE,
        "flush did not return once the lines were written"
    );

    assert_eq!(String::from_utf8(written)?, lines.concat());
    assert!(
        sink.writes().iter().all(|write| write.ends_with(b"\n")),
        "a write ends inside a line"
    );
    assert_eq!(dropped.get(), 0);
    Ok(())
}

#[test]
fn a_burst_is_written_in_one_batch() -> TestResult {
    let sink = Recorder::held();
    let log = Log::spawn(sink.clone(), ROOMY, Counter::new())?;
    send_all(&log, &["first\n".to_owned()]);
    sink.wait_entered();
    let burst: Vec<String> = (0..500).map(|n| format!("burst {n}\n")).collect();
    send_all(&log, &burst);

    sink.release();
    assert!(flush_time(&log, LONG) < AT_ONCE);

    let writes = sink.writes();
    assert_eq!(writes.len(), 2, "the queued lines go out in one write");
    assert_eq!(writes[0], b"first\n");
    assert_eq!(writes[1], burst.concat().into_bytes());
    Ok(())
}

#[test]
fn a_single_line_is_written_without_a_flush() -> TestResult {
    let sink = Recorder::default();
    let log = Log::spawn(sink.clone(), ROOMY, Counter::new())?;

    send_all(&log, &["first\n".to_owned()]);
    sink.wait_until("the first line was not written", |recorded| {
        recorded.writes.len() == 1
    });
    // The writer has emptied its buffer and gone back to waiting, or is about to.
    send_all(&log, &["second\n".to_owned()]);
    sink.wait_until("the second line was not written", |recorded| {
        recorded.writes.len() == 2
    });

    assert_eq!(sink.writes(), [&b"first\n"[..], &b"second\n"[..]]);
    Ok(())
}

#[test]
fn full_queue_drops_whole_lines_without_blocking() -> TestResult {
    const ACCEPTED: usize = 8;
    const DROPPED: u64 = 3;
    let line = |n: usize| format!("line {n:>10}\n");
    let length = line(0).len();
    let fits = "fits\n".to_owned();
    // Room for the accepted lines and for one shorter one, not for one more of their length.
    let capacity = ACCEPTED * length + fits.len();

    let sink = Recorder::held();
    let dropped = Counter::new();
    let log = Log::spawn(sink.clone(), capacity, dropped.clone())?;
    // The writer takes the first line out of the queue before the others arrive: the line it is
    // writing still counts against the capacity.
    send_all(&log, &[line(0)]);
    sink.wait_entered();
    send_all(&log, &(1..ACCEPTED).map(line).collect::<Vec<_>>());
    assert_eq!(
        dropped.get(),
        0,
        "every line up to the capacity is accepted"
    );

    let over: Vec<String> = (0..DROPPED).map(|_| line(99)).collect();
    send_all(&log, &over);
    assert_eq!(dropped.get(), DROPPED, "each line that does not fit");
    send_all(&log, std::slice::from_ref(&fits));
    assert_eq!(dropped.get(), DROPPED, "a line that fills the rest fits");
    send_all(&log, &["\n".to_owned()]);
    assert_eq!(dropped.get(), DROPPED + 1, "nothing fits in a full queue");

    sink.release();
    assert!(flush_time(&log, LONG) < AT_ONCE);
    let expected = (0..ACCEPTED).map(line).collect::<String>() + &fits;
    assert_eq!(String::from_utf8(sink.take())?, expected);

    send_all(&log, &[line(100)]);
    assert!(flush_time(&log, LONG) < AT_ONCE);
    assert_eq!(
        String::from_utf8(sink.take())?,
        line(100),
        "written lines free their room"
    );
    assert_eq!(dropped.get(), DROPPED + 1);
    Ok(())
}

// A buffer that grew would copy every queued line under the lock, with all the senders waiting.
#[test]
fn the_buffer_has_room_for_the_whole_capacity_before_and_after_a_batch() -> TestResult {
    const CAPACITY: usize = 100_000;
    let sink = Recorder::held();
    let log = Log::spawn(sink.clone(), CAPACITY, Counter::new())?;
    assert!(room(&log) >= CAPACITY);

    send_all(&log, &["first\n".to_owned()]);
    sink.wait_entered();
    assert!(room(&log) >= CAPACITY);
    Ok(())
}

#[test]
fn a_written_buffer_takes_the_next_lines_empty_and_with_its_room() -> TestResult {
    const CAPACITY: usize = 100_000;
    let lines = ["first\n", "second\n", "third\n"].map(str::to_owned);
    let sink = Recorder::default();
    let log = Log::spawn(sink.clone(), CAPACITY, Counter::new())?;
    // Two batches, so that each of the two buffers has been written once.
    for line in &lines[..2] {
        send_all(&log, std::slice::from_ref(line));
        flush_time(&log, LONG);
    }

    sink.lock().held = true;
    send_all(&log, &lines[2..]);
    sink.wait_until("the writer did not take the third line", |recorded| {
        recorded.entered == 3
    });
    assert!(room(&log) >= CAPACITY);
    let left = log.shared.lock().lines.clone();
    assert!(left.is_empty(), "the buffer still holds {left:?}");

    sink.release();
    flush_time(&log, LONG);
    assert_eq!(sink.writes(), lines.map(String::into_bytes));
    Ok(())
}

#[test]
fn debug_output_leaves_out_the_queued_lines() -> TestResult {
    let sink = Recorder::held();
    let log = Log::spawn(sink.clone(), ROOMY, Counter::new())?;
    send_all(&log, &["first\n".to_owned()]);
    sink.wait_entered();
    let queued = "queued line\n".to_owned();
    send_all(&log, std::slice::from_ref(&queued));

    let shown = format!("{log:?}");
    assert!(shown.starts_with("Log {"), "{shown}");
    let bytes = format!("{:?}", queued.as_bytes());
    for form in ["queued line", bytes.trim_matches(['[', ']'])] {
        assert!(!shown.contains(form), "{form} in {shown}");
    }
    Ok(())
}

#[test]
fn flush_returns_at_timeout_when_sink_is_blocked() -> TestResult {
    let sink = Recorder::held();
    let log = Log::spawn(sink, ROOMY, Counter::new())?;
    send_all(&log, &["stuck\n".to_owned()]);

    let bound = Duration::from_millis(100);
    let waited = flush_time(&log, bound);
    assert!(waited >= bound, "gave up after {waited:?}");
    assert!(waited < AT_ONCE, "gave up after {waited:?}");

    let exiting = log.clone();
    let waited = bounded("flush", move || {
        let asked = Instant::now();
        exiting.flush();
        asked.elapsed()
    });
    assert!(waited >= EXIT_WAIT, "an exit gave up after {waited:?}");
    assert!(
        waited < EXIT_WAIT + AT_ONCE,
        "an exit gave up after {waited:?}"
    );
    Ok(())
}

/// A sink that asks another thread before each write of its own ends.
struct Fed {
    asks: mpsc::SyncSender<()>,
    answers: mpsc::Receiver<()>,
    sink: Recorder,
}

impl io::Write for Fed {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        // Both fail once the feeding thread has stopped, and the writer then runs dry.
        if self.asks.send(()).is_ok() {
            let _ = self.answers.recv();
        }
        self.sink.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn flush_ends_while_other_threads_keep_logging() -> TestResult {
    let sink = Recorder::default();
    let (asks, asked) = mpsc::sync_channel(1);
    let (answer, answers) = mpsc::sync_channel(1);
    let fed = Fed {
        asks,
        answers,
        sink: sink.clone(),
    };
    let log = Log::spawn(fed, ROOMY, Counter::new())?;
    // The queue is never empty when a write ends, so a flush that waited for that would not end.
    let stop = Arc::new(AtomicBool::new(false));
    let (feeding, stopped) = (log.clone(), Arc::clone(&stop));
    thread::spawn(move || {
        for () in asked {
            if stopped.load(Ordering::Acquire) {
                break;
            }
            send(&feeding, b"more\n");
            if answer.send(()).is_err() {
                break;
            }
        }
    });

    send_all(&log, &["first\n".to_owned()]);
    sink.wait_until("the writer did not keep writing", |recorded| {
        recorded.writes.len() >= 3
    });
    send_all(&log, &["marker\n".to_owned()]);
    let waited = flush_time(&log, LONG);
    let written = sink.bytes();
    stop.store(true, Ordering::Release);

    assert!(waited < AT_ONCE, "flush took {waited:?}");
    assert!(
        written
            .split_inclusive(|&byte| byte == b'\n')
            .any(|line| line == b"marker\n"),
        "flush returned before the line queued ahead of it was written"
    );
    Ok(())
}

// The lines of the flush leave in the second batch. The first write ends late in the wait and the
// second never does, so a bound that started again with each batch would be passed.
#[test]
fn a_batch_that_ends_does_not_restart_the_bound_of_a_flush() -> TestResult {
    const BOUND: Duration = Duration::from_secs(2);
    const LATE: Duration = Duration::from_secs(1);
    let sink = Recorder::default();
    let (asks, asked) = mpsc::sync_channel(1);
    let (answer, answers) = mpsc::sync_channel(1);
    let fed = Fed {
        asks,
        answers,
        sink: sink.clone(),
    };
    let log = Log::spawn(fed, ROOMY, Counter::new())?;
    send_all(&log, &["first\n".to_owned()]);
    asked.recv_timeout(OUTER)?;
    send_all(&log, &["second\n".to_owned()]);

    let started = Instant::now();
    let flushed = flush_aside(&log, &sink, BOUND);
    assert!(
        asked.recv_timeout(LATE).is_err(),
        "a second write began during the first"
    );
    answer.send(())?;
    flushed.recv_timeout(OUTER)?;
    let waited = started.elapsed();

    assert!(waited >= BOUND, "gave up after {waited:?}");
    assert!(waited < BOUND + LATE, "gave up after {waited:?}");
    Ok(())
}

// The bound is one the test cannot reach, so that only the end of the batch can end the waits.
#[test]
fn the_end_of_a_batch_wakes_every_flush_that_waits_for_it() -> TestResult {
    let sink = Recorder::held();
    let log = Log::spawn(sink.clone(), ROOMY, Counter::new())?;
    send_all(&log, &["first\n".to_owned()]);

    let flushes = [(); 2].map(|()| flush_aside(&log, &sink, 4 * OUTER));
    for flushed in &flushes {
        assert!(
            flushed.recv_timeout(ABSENCE).is_err(),
            "flush returned while the line was not written"
        );
    }
    sink.release();
    for flushed in flushes {
        let written = flushed
            .recv_timeout(OUTER)
            .map_err(|_late| "a waiting flush was not woken by the end of its batch")?;
        assert_eq!(written, b"first\n");
    }
    Ok(())
}

/// What a [`Scripted`] sink does with one write.
enum Step {
    Take(usize),
    Fail(io::ErrorKind),
}

/// A sink that spends one step on each write, and takes everything once none is left.
struct Scripted {
    steps: std::vec::IntoIter<Step>,
    sink: Recorder,
}

impl Scripted {
    fn new(steps: Vec<Step>, sink: &Recorder) -> Self {
        Self {
            steps: steps.into_iter(),
            sink: sink.clone(),
        }
    }
}

impl io::Write for Scripted {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self.steps.next() {
            Some(Step::Take(most)) => self.sink.write(&buf[..buf.len().min(most)]),
            Some(Step::Fail(kind)) => Err(kind.into()),
            None => self.sink.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn a_failing_sink_neither_stops_the_writer_nor_counts_drops() -> TestResult {
    let lost = "lost line\n".to_owned();
    let kept = "kept line\n".to_owned();
    let sink = Recorder::default();
    let failing = Scripted::new(vec![Step::Fail(io::ErrorKind::BrokenPipe)], &sink);
    let dropped = Counter::new();
    // Room for one line: the second fits only if the failed one has left the queue.
    let log = Log::spawn(failing, lost.len(), dropped.clone())?;

    send_all(&log, &[lost]);
    assert!(
        flush_time(&log, LONG) < AT_ONCE,
        "a line that cannot be written is not waited for"
    );
    send_all(&log, std::slice::from_ref(&kept));
    assert!(flush_time(&log, LONG) < AT_ONCE);

    assert_eq!(String::from_utf8(sink.bytes())?, kept);
    assert_eq!(dropped.get(), 0, "a failed write is not a drop");
    Ok(())
}

#[test]
fn a_sink_that_takes_part_of_a_write_gets_every_line_whole() -> TestResult {
    let lines = ["longer than one write\n", "and so is this one\n"].map(str::to_owned);
    let sink = Recorder::default();
    // As a pipe may do.
    let steps = vec![
        Step::Take(3),
        Step::Fail(io::ErrorKind::Interrupted),
        Step::Take(3),
    ];
    let log = Log::spawn(Scripted::new(steps, &sink), ROOMY, Counter::new())?;

    send_all(&log, &lines);
    assert!(flush_time(&log, LONG) < AT_ONCE);
    assert_eq!(String::from_utf8(sink.bytes())?, lines.concat());
    Ok(())
}

/// A write that fails, as on a full disk.
const FAIL: Step = Step::Fail(io::ErrorKind::StorageFull);

/// What a sink that follows `steps` has taken of three batches: `one` and `two`, `three`, `four`.
fn taken_by(steps: Vec<Step>) -> TestResult<String> {
    let sink = Recorder::default();
    let log = Log::spawn(Scripted::new(steps, &sink), ROOMY, Counter::new())?;
    // Handed over together, so that the writer cannot take `one` before `two` is there.
    for batch in ["one\ntwo\n", "three\n", "four\n"] {
        send_all(&log, &[batch.to_owned()]);
        assert!(flush_time(&log, LONG) < AT_ONCE, "flush waited");
        let queue = log.shared.lock();
        assert_eq!(queue.written, queue.queued, "{batch:?}: bytes counted");
    }
    Ok(String::from_utf8(sink.bytes())?)
}

#[test]
fn a_line_cut_by_a_failed_write_is_not_joined_to_the_next() -> TestResult {
    let taken = taken_by(vec![Step::Take(5), FAIL])?;
    assert_eq!(taken, "one\nt\nthree\nfour\n");

    // Only the end of `one` is missing.
    let taken = taken_by(vec![Step::Take(3), FAIL])?;
    assert_eq!(taken, "one\nthree\nfour\n");
    Ok(())
}

#[test]
fn a_cut_line_is_ended_later_if_its_end_cannot_be_written_either() -> TestResult {
    let taken = taken_by(vec![Step::Take(5), FAIL, FAIL])?;
    assert_eq!(taken, "one\nt\nfour\n");
    Ok(())
}

#[test]
fn a_write_that_fails_between_two_lines_leaves_no_empty_line() -> TestResult {
    // A sink that takes no byte fails the write too.
    for failure in [FAIL, Step::Take(0)] {
        let taken = taken_by(vec![Step::Take(4), failure])?;
        assert_eq!(taken, "one\nthree\nfour\n");
    }
    Ok(())
}

#[test]
fn a_write_that_fails_at_once_leaves_no_empty_line() -> TestResult {
    let taken = taken_by(vec![FAIL])?;
    assert_eq!(taken, "three\nfour\n");
    Ok(())
}

// The subscriber may flush its writer on any thread that logs, a data-plane one included.
#[test]
fn the_subscriber_flush_does_not_wait_for_the_writer() -> TestResult {
    let sink = Recorder::held();
    let log = Log::spawn(sink.clone(), ROOMY, Counter::new())?;
    send_all(&log, &["stuck\n".to_owned()]);
    sink.wait_entered();

    let waited = bounded("flush", move || {
        let asked = Instant::now();
        io::Write::flush(&mut &log).map(|()| asked.elapsed())
    })?;
    // A flush that waited for the held line would take all of this.
    assert!(waited < EXIT_WAIT, "waited {waited:?}");
    Ok(())
}

/// A sink with a bug: it panics at its first write, once it is let go.
struct PanicsOnRelease(Recorder);

impl io::Write for PanicsOnRelease {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.write_all(buf)?;
        panic!("test sink: simulated bug in the writer");
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn a_panic_of_the_sink_ends_every_wait() -> TestResult {
    let line = "doomed\n".to_owned();
    let sink = Recorder::held();
    let dropped = Counter::new();
    let log = Log::spawn(
        PanicsOnRelease(sink.clone()),
        2 * line.len(),
        dropped.clone(),
    )?;
    send_all(&log, std::slice::from_ref(&line));
    sink.wait_entered();

    // The standard panic hook runs before the writer unwinds, and a backtrace can take seconds:
    // the bound is one the test cannot reach, so that only the end of the writer can end it.
    let flushes = [(); 2].map(|()| flush_aside(&log, &sink, 4 * OUTER));
    for flushed in &flushes {
        assert!(
            flushed.recv_timeout(ABSENCE).is_err(),
            "flush returned while the writer was still writing"
        );
    }
    sink.release();
    for flushed in flushes {
        flushed
            .recv_timeout(OUTER)
            .map_err(|_late| "a waiting flush was not woken by the end of the writer")?;
    }
    assert!(flush_time(&log, LONG) < AT_ONCE, "a later flush waited");

    send_all(&log, &vec![line; 10]);
    assert_eq!(dropped.get(), 0, "lines after the writer are not drops");
    assert!(flush_time(&log, LONG) < AT_ONCE);
    Ok(())
}

/// A sink that notes, as each write begins, how many bytes the log counts as written.
struct Audited {
    log: Arc<OnceLock<Log>>,
    received: u64,
    /// The count of the log and the bytes this sink had received, for each write.
    counts: Arc<Mutex<Vec<(u64, u64)>>>,
    sink: Recorder,
}

impl io::Write for Audited {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let log = self
            .log
            .get()
            .expect("the log is set before its first line");
        let counted = log.shared.lock().written;
        self.counts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((counted, self.received));
        let taken = self.sink.write(buf)?;
        self.received += u64::try_from(taken).expect("a length fits in 64 bits");
        Ok(taken)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Logs `lines` lines that start with `prefix` and checks that flush waits for all of them.
fn send_and_flush(log: &Log, sink: &Recorder, prefix: &str, lines: usize) {
    let sent: Vec<String> = (0..lines).map(|n| format!("{prefix}{n}\n")).collect();
    for line in &sent {
        send(log, line.as_bytes());
    }
    let asked = Instant::now();
    log.flush_within(LONG);
    assert!(asked.elapsed() < LONG, "{prefix:?}: flush timed out");

    let written = String::from_utf8(sink.bytes()).expect("the lines are text");
    let got: Vec<&str> = written
        .split_inclusive('\n')
        .filter(|line| line.starts_with(prefix))
        .collect();
    assert_eq!(got, sent, "{prefix:?}: lines written when flush returned");
}

// The rounds are fixed, so a loaded machine makes the same checks as an idle one, only later.
// Each ends with nothing left to write: a wake-up lost in its last batch has no later batch to
// make up for it.
#[test]
fn concurrent_senders_and_flush_lose_no_line() -> TestResult {
    const ROUNDS: usize = 100;
    const SENDERS: usize = 4;
    const LINES: usize = 8;
    let sink = Recorder::default();
    let counts = Arc::new(Mutex::new(Vec::new()));
    let own_log = Arc::new(OnceLock::new());
    let audited = Audited {
        log: Arc::clone(&own_log),
        received: 0,
        counts: Arc::clone(&counts),
        sink: sink.clone(),
    };
    let dropped = Counter::new();
    let log = Log::spawn(audited, ROOMY, dropped.clone())?;
    own_log
        .set(log.clone())
        .map_err(|_log| "the log was already set")?;

    let (senders_log, seen) = (log.clone(), sink.clone());
    bounded("the rounds", move || {
        let (log, sink) = (&senders_log, &seen);
        thread::scope(|scope| {
            // One thread per sender for all the rounds: starting them is what a loaded machine
            // is slowest at. A sender that fails closes its channels, which ends the others.
            let senders: Vec<_> = (0..SENDERS)
                .map(|sender| {
                    let (start, starts) = mpsc::sync_channel(1);
                    let (end, ends) = mpsc::sync_channel(1);
                    scope.spawn(move || {
                        for round in starts {
                            send_and_flush(log, sink, &format!("{round} {sender} "), LINES);
                            if end.send(()).is_err() {
                                break;
                            }
                        }
                    });
                    (start, ends)
                })
                .collect();
            for round in 0..ROUNDS {
                for (start, _) in &senders {
                    start.send(round).expect("a sender failed");
                }
                for (_, ends) in &senders {
                    ends.recv().expect("a sender failed");
                }
            }
        });
    });
    assert!(
        flush_time(&log, LONG) < AT_ONCE,
        "flush waited with nothing left to write"
    );
    let written = String::from_utf8(sink.bytes())?;
    assert_eq!(written.lines().count(), ROUNDS * SENDERS * LINES);
    assert_eq!(dropped.get(), 0);

    // A count that runs ahead makes a flush return early only if one is waiting at that moment.
    // Here it shows at the next write, whether or not a flush was there.
    for (counted, received) in &*counts.lock().unwrap_or_else(PoisonError::into_inner) {
        assert_eq!(counted, received, "bytes counted as written at a new write");
    }
    Ok(())
}
