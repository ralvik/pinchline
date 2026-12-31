//! The ways a run can end, each driven through `supervise` to its exit code.
//!
//! The task that serves, the signals and the panic watch are stand-ins the test controls, so no
//! signal is sent, no panic hook is installed and nothing sleeps. `supervise` is polled by hand:
//! one poll takes in all that has happened, so what it has not done yet can be asserted too.

use std::error::Error;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Waker};
use std::time::Duration;

use pinchline::RunError;
use tokio::sync::oneshot::error::TryRecvError;
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;

use super::{Ending, Outcome, exit_code, supervise};

#[path = "test_support/watchdog.rs"]
mod watchdog;

type TestResult = Result<(), Box<dyn Error>>;

/// Tells "never" from "late"; the waits themselves take microseconds.
const LIMIT: Duration = Duration::from_secs(10);

/// Wall-clock ceiling of a test.
///
/// Above [`LIMIT`], so that a run that never ends fails with the
/// test's own error and only a stuck poll reaches this one.
const STUCK: Duration = Duration::from_secs(30);

/// Runs `test` on a real-clock runtime under [`watchdog::watched`].
///
/// The error crosses the thread as text.
fn bounded<Fut: Future<Output = TestResult>>(
    test: impl FnOnce() -> Fut + Send + 'static,
) -> TestResult {
    watchdog::watched(STUCK, false, || async {
        test().await.map_err(|error| error.to_string())
    })?;
    Ok(())
}

/// A running `supervise` and everything it reacts to.
struct Run {
    supervising: Pin<Box<dyn Future<Output = Ending>>>,
    /// Ends the serving task with a result; dropped without one, it makes the task panic.
    finish: oneshot::Sender<Result<(), RunError>>,
    /// Receives the request to drain.
    stopped: oneshot::Receiver<()>,
    signals: mpsc::Sender<()>,
    /// The first panic, as the watch announces it, and its lasting answer.
    first_panic: Option<oneshot::Sender<()>>,
    panicked: Arc<AtomicBool>,
}

impl Run {
    fn start() -> Self {
        let (finish, finished) = oneshot::channel();
        let app = tokio::spawn(async move {
            finished
                .await
                .expect("the serving task panics: the test asked for it")
        });
        let (stop, stopped) = oneshot::channel();
        let (signals, mut received) = mpsc::channel(2);
        let (first_panic, announced) = oneshot::channel::<()>();
        let panicked = Arc::new(AtomicBool::new(false));
        let watched = Arc::clone(&panicked);
        let supervising = Box::pin(supervise(
            app,
            move |cx| received.poll_recv(cx),
            async move {
                if announced.await.is_err() {
                    // No panic can come any more, which is not a panic.
                    std::future::pending::<()>().await;
                }
            },
            move || watched.load(Ordering::SeqCst),
            stop,
        ));
        let mut run = Self {
            supervising,
            finish,
            stopped,
            signals,
            first_panic: Some(first_panic),
            panicked,
        };
        run.assert_waiting();
        assert!(!run.drain_requested(), "nothing has happened yet");
        run
    }

    /// Asserts that `supervise`, given all that has happened so far, still waits.
    fn assert_waiting(&mut self) {
        let polled = self
            .supervising
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()));
        assert!(polled.is_pending(), "the run ended early: {polled:?}");
    }

    fn drain_requested(&mut self) -> bool {
        match self.stopped.try_recv() {
            Ok(()) => true,
            Err(TryRecvError::Empty) => false,
            Err(TryRecvError::Closed) => panic!("the request to drain can never come"),
        }
    }

    fn signal(&self) -> TestResult {
        self.signals.try_send(())?;
        Ok(())
    }

    /// A panic as the hook reports it: only the first is announced.
    fn panic(&mut self) {
        self.panicked.store(true, Ordering::SeqCst);
        if let Some(announce) = self.first_panic.take() {
            // The announcement has no listener once the drain was asked for.
            let _ = announce.send(());
        }
    }

    /// What the process ends with once the serving task has returned `result`.
    async fn ends_after(self, result: Result<(), RunError>) -> Result<Outcome, Box<dyn Error>> {
        self.finish
            .send(result)
            .map_err(|_unsent| "the serving task is gone")?;
        Ok(Outcome::ended(&timeout(LIMIT, self.supervising).await?))
    }

    /// What the process ends with while the serving task is still draining.
    async fn ends_now(self) -> Result<Outcome, Box<dyn Error>> {
        let ending = timeout(LIMIT, self.supervising).await?;
        assert!(!self.finish.is_closed(), "the drain was still running");
        Ok(Outcome::ended(&ending))
    }
}

#[test]
fn a_signal_and_a_clean_drain_succeed() -> TestResult {
    bounded(|| async {
        let mut run = Run::start();

        run.signal()?;
        run.assert_waiting();
        assert!(run.drain_requested(), "the signal starts the drain");

        let outcome = run.ends_after(Ok(())).await?;
        assert_eq!(outcome.code, 0);
        assert_eq!(outcome.stderr, "");
        Ok(())
    })
}

#[test]
fn a_panic_starts_a_drain_that_ends_in_failure() -> TestResult {
    bounded(|| async {
        let mut run = Run::start();

        run.panic();
        run.assert_waiting();
        assert!(run.drain_requested(), "the panic starts the drain");

        assert_eq!(run.ends_after(Ok(())).await?.code, 1);
        Ok(())
    })
}

#[test]
fn a_panic_during_the_drain_of_a_signal_ends_in_failure() -> TestResult {
    bounded(|| async {
        let mut run = Run::start();
        run.signal()?;
        run.assert_waiting();
        assert!(run.drain_requested());

        run.panic();
        run.assert_waiting();

        assert_eq!(run.ends_after(Ok(())).await?.code, 1);
        Ok(())
    })
}

#[test]
fn the_first_signal_after_a_panic_lets_the_drain_finish() -> TestResult {
    bounded(|| async {
        let mut run = Run::start();
        run.panic();
        run.assert_waiting();
        assert!(run.drain_requested());

        run.signal()?;
        run.assert_waiting();

        assert_eq!(run.ends_after(Ok(())).await?.code, 1);
        Ok(())
    })
}

#[test]
fn the_second_signal_after_a_panic_gives_up_on_the_drain() -> TestResult {
    bounded(|| async {
        let mut run = Run::start();
        run.panic();
        run.assert_waiting();
        run.signal()?;
        run.assert_waiting();

        run.signal()?;

        assert_eq!(run.ends_now().await?.code, 1);
        Ok(())
    })
}

#[test]
fn a_second_signal_gives_up_on_the_drain() -> TestResult {
    bounded(|| async {
        let mut run = Run::start();
        run.signal()?;
        run.assert_waiting();

        run.signal()?;

        assert_eq!(run.ends_now().await?.code, 1);
        Ok(())
    })
}

#[test]
fn a_panic_of_the_serving_task_ends_in_failure() -> TestResult {
    bounded(|| async {
        let run = Run::start();

        drop(run.finish);

        let ending = timeout(LIMIT, run.supervising).await?;
        assert!(matches!(ending, Ending::ControlPanic), "{ending:?}");
        assert_eq!(Outcome::ended(&ending).code, 1);
        Ok(())
    })
}

#[test]
fn a_failed_startup_ends_in_failure_with_its_message() -> TestResult {
    bounded(|| async {
        let run = Run::start();

        let outcome = run
            .ends_after(Err(RunError::Bind {
                addr: "127.0.0.1:8080".parse()?,
                source: io::Error::other("the port is taken"),
            }))
            .await?;

        assert_eq!(outcome.code, 1);
        assert_eq!(
            outcome.stderr,
            "error: cannot bind 127.0.0.1:8080: the port is taken\n"
        );
        Ok(())
    })
}

#[test]
fn exit_code_maps_every_ending() {
    let table = [
        // Nothing was ever served.
        (
            Ending::StartupFailed(RunError::Signal(io::Error::other("test"))),
            1,
        ),
        // A drain that a signal started, forced stop included, is the normal way to stop.
        (Ending::DrainedBySignal, 0),
        // The supervisor must restart after a panic, even though the drain was orderly.
        (Ending::DrainedByPanic, 1),
        // A second signal gives up on the drain.
        (Ending::SecondSignal, 1),
        // The task that runs the drain is gone, so there was no drain at all.
        (Ending::ControlPanic, 1),
    ];
    for (ending, expected) in table {
        assert_eq!(exit_code(&ending), expected, "{ending:?}");
    }
}
