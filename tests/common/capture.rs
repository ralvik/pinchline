//! What the proxy logs, collected from `tracing` for a test on a current-thread runtime.

use std::io;
use std::sync::{Arc, LazyLock, Mutex};

use tracing::Dispatch;
use tracing::level_filters::LevelFilter;

/// Collects what `tracing` writes while the guard of [`capture`] lives.
#[derive(Clone, Debug, Default)]
pub struct Capture(Arc<Mutex<Vec<u8>>>);

impl io::Write for Capture {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .expect("the capture lock is never held across a panic")
            .extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl tracing_subscriber::fmt::MakeWriter<'_> for Capture {
    type Writer = Self;

    fn make_writer(&self) -> Self {
        self.clone()
    }
}

impl Capture {
    /// Everything written so far, as written.
    pub fn text(&self) -> String {
        let bytes = self
            .0
            .lock()
            .expect("the capture lock is never held across a panic")
            .clone();
        String::from_utf8(bytes).expect("tracing writes UTF-8")
    }

    /// The JSON lines written so far.
    pub fn lines(&self) -> Vec<serde_json::Value> {
        self.text()
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect()
    }

    /// The lines whose `event.name` is `event`.
    pub fn named(&self, event: &str) -> Vec<serde_json::Value> {
        self.lines()
            .into_iter()
            .filter(|line| line["fields"]["event.name"] == event)
            .collect()
    }
}

/// Captures every event of this thread, at every level, until the guard drops.
///
/// The proxy runs on the test's own current-thread runtime, so its tasks log on this thread.
///
/// While only one subscriber is registered in the process, `tracing` lets the first thread that
/// reaches an event decide for every thread whether it is wanted, so a test with no subscriber
/// would turn the event off here. With two or more it asks all of them, so one stays registered
/// from before the first capture. It must enable no level: `tracing` then skips every event
/// before its cache until the capture is registered.
pub fn capture() -> (Capture, tracing::subscriber::DefaultGuard) {
    static SILENT: LazyLock<Dispatch> = LazyLock::new(|| {
        Dispatch::new(
            tracing_subscriber::fmt()
                .with_max_level(LevelFilter::OFF)
                .finish(),
        )
    });
    LazyLock::force(&SILENT);
    let capture = Capture::default();
    let guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .json()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(capture.clone())
            .finish(),
    );
    (capture, guard)
}
