//! The thread that bounds a test in real time, shared by the unit tests of the library and of the
//! binary.

use std::sync::mpsc::RecvTimeoutError;
use std::time::Duration;

/// Runs `body` on a runtime of its own thread, failing the test after `limit`.
///
/// The runtime is current-thread, with a paused clock if `paused`, and `limit` is real time.
/// A timeout inside the test cannot catch a poll that loops without yielding, because the
/// timeout is itself polled by the stuck task: a regression of that kind would hang the suite,
/// not fail it. A panic in `body` is re-raised unchanged. The stuck thread is leaked, which is
/// acceptable because the test process exits right after.
pub(crate) fn watched<F, Fut>(limit: Duration, paused: bool, body: F) -> Fut::Output
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output: Send + 'static>,
{
    let (done, finished) = std::sync::mpsc::sync_channel(1);
    let worker = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(paused)
            .build()
            .expect("test runtime builds");
        let output = runtime.block_on(body());
        // Shut down before the report, so that a task stuck in its drop fails the test too.
        drop(runtime);
        // The receiver is gone only after the timeout below already failed the test.
        let _ = done.send(output);
    });
    match finished.recv_timeout(limit) {
        Ok(output) => output,
        Err(RecvTimeoutError::Timeout) => {
            panic!(
                "test body did not finish in {limit:?}: a poll spins without yielding, nothing wakes it, or the shutdown blocks"
            )
        }
        Err(RecvTimeoutError::Disconnected) => match worker.join() {
            Err(panic) => std::panic::resume_unwind(panic),
            Ok(()) => panic!("test thread ended without reporting completion"),
        },
    }
}
