// A head deadline that fires while the request body is still being written: the dispatch, and the
// body reservation it owns, is dropped before the slot is given back, so the request woken by that
// slot finds the budget already free. Real loopback sockets, so the clock is never paused.

use std::sync::{Arc, Mutex};
use std::task::{Context, Wake, Waker};
use std::time::Duration;

use super::{TestResult, bounded_io, serve};
use crate::state::Shared;
use crate::test_support::{Behaviour, MiniUpstream, PoolRef, one_pool_config};

/// The request body: larger than what the loopback buffers between proxy and upstream hold, so
/// the dispatch is still writing it when the deadline fires.
const BODY_BYTES: usize = 24 * 1024 * 1024;

/// How long the request may take to be read, probed and admitted; it takes a fraction of this.
const ADMITTED_WITHIN: Duration = Duration::from_secs(30);

/// A waker that records, the first time it is woken, the bytes the body budget holds.
struct BudgetAtWake {
    shared: Arc<Shared>,
    seen: Mutex<Option<u64>>,
}

impl BudgetAtWake {
    fn seen(&self) -> Option<u64> {
        *self.seen.lock().expect("the probe lock is never poisoned")
    }
}

impl Wake for BudgetAtWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let used = self.shared.body_budget.used();
        self.seen
            .lock()
            .expect("the probe lock is never poisoned")
            .get_or_insert(used);
    }
}

// Under a watchdog: the waiter is polled inside the request's own task, so a pick that loops
// without yielding would stall every timeout of the test with it.
#[test]
fn head_timeout_drops_the_dispatch_before_the_slot_is_released() -> TestResult {
    bounded_io(slot_released_after_the_dispatch)
}

async fn slot_released_after_the_dispatch() -> TestResult {
    let holding = MiniUpstream::start(Behaviour::Hold).await;
    let config = one_pool_config(
        "\"m\"",
        &format!("\"http://{}\"", holding.addr()),
        "max_in_flight = 1\nmax_queue_depth = 4\nqueue_timeout = \"30s\"",
        &format!(
            "default_pool = \"main\"\n\
             [limits]\nmax_body_bytes = {max_body}\n\
             [timeouts]\nrequest_total = \"500ms\"",
            max_body = 32 * 1024 * 1024
        ),
    )?;
    let shared = Arc::new(Shared::new(&config));
    let pool = PoolRef::of(&shared, 0);
    let upstream = Arc::clone(&pool.upstreams()[0]);
    let body = format!(r#"{{"model":"m","prompt":"{}"}}"#, "a".repeat(BODY_BYTES));
    let request = format!(
        "POST /v1/completions HTTP/1.1\r\nhost: t\r\ncontent-type: application/json\r\n\
         content-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    let probe = Arc::new(BudgetAtWake {
        shared: Arc::clone(&shared),
        seen: Mutex::new(None),
    });
    let waker = Waker::from(Arc::clone(&probe));
    let mut waiting = Box::pin(pool.admit_slot());

    // Polled once, as soon as the request holds the only slot: the next release wakes it.
    let queue = async {
        tokio::time::timeout(ADMITTED_WITHIN, async {
            while upstream.in_flight() == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .map_err(|_elapsed| "the request never took the slot")?;
        assert!(
            waiting
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending(),
            "the only slot is taken"
        );
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let (answer, queued) = tokio::join!(serve(&shared, request), queue);
    queued?;
    let answer = answer?;

    assert_eq!(answer.status, 504, "the head deadline fires");
    assert_eq!(holding.accepted(), 1);
    assert_eq!(
        probe.seen(),
        Some(0),
        "the waiter woken by the slot finds the body's reservation already released"
    );
    drop(waiting);
    assert_eq!(shared.body_budget.used(), 0);
    Ok(())
}
