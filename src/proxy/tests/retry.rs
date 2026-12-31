// The connect step of `forward`: the retry happens once, a failure is recorded before the retry
// pick reads the pool's mode, a success resets the series, and the head deadline counts from after
// the connect. Real loopback sockets, so the clock is never paused.

use std::sync::Arc;
use std::time::Duration;

use super::{
    TestResult, assert_never_dialed, bounded_io, hold_every_permit, one_slot_each, quiet_listener,
    routed_post, serve, streaming_post,
};
use crate::metrics::Outcome;
use crate::pool::{Error, Pool, Slot, State, Upstream};
use crate::state::Shared;
use crate::test_support::{Behaviour, MiniUpstream, PoolRef, closed_port, one_pool_config};
use crate::upstream::ConnectError;

/// A pool `main` of `upstreams` (quoted, comma separated) with `max_in_flight` and the given
/// `[timeouts]` lines.
fn shared_for(
    upstreams: &str,
    max_in_flight: u32,
    timeouts: &str,
) -> Result<Arc<Shared>, Box<dyn std::error::Error>> {
    let config = one_pool_config(
        "\"m\"",
        upstreams,
        &format!("max_in_flight = {max_in_flight}"),
        &format!("default_pool = \"main\"\n[timeouts]\n{timeouts}"),
    )?;
    Ok(Arc::new(Shared::new(&config)))
}

/// Records a remote connect failure on `slot`, as `forward` does, and gives the slot back.
fn fail_connect(slot: Result<Slot, Error>) -> TestResult {
    let mut slot = slot.map_err(|error| format!("pick: {error}"))?;
    slot.record_connect(Err(&ConnectError::Connect));
    Ok(())
}

/// The upstream of `pool` at `index`.
fn nth(pool: &Pool, index: usize) -> &Arc<Upstream> {
    &pool.upstreams()[index]
}

// [dead1, dead2, live] with `max_in_flight = 1` and the slot of `live` held: the request can only
// go to a dead upstream, fails, retries on the other dead one, fails again and answers `502`.
// Each dead upstream counts exactly one failure (a third attempt bouncing back to one of them
// would still answer `502`), and `live` is never dialed.
#[test]
fn a_second_connect_failure_is_not_retried_again() -> TestResult {
    bounded_io(|| async {
        let (live, live_addr) = quiet_listener()?;
        let (first, second) = (closed_port(), closed_port());
        let (dead1, dead2) = (first.addr(), second.addr());
        let config = one_pool_config(
            "\"m\"",
            &format!("\"http://{dead1}\", \"http://{dead2}\", \"http://{live_addr}\""),
            "max_in_flight = 1",
            "default_pool = \"main\"",
        )?;
        let shared = Arc::new(Shared::new(&config));

        // `admit` connects nowhere, so arranging the slots this way costs no connect failure.
        let mut slots = one_slot_each(&PoolRef::of(&shared, 0), 3).await?;
        let live_at = slots
            .iter()
            .position(|slot| slot.upstream().config().identity().as_str() == live_addr.to_string())
            .ok_or("one slot is on `live`")?;
        let held = slots.swap_remove(live_at);
        let dead: Vec<_> = slots
            .iter()
            .map(|slot| Arc::clone(slot.upstream()))
            .collect();
        drop(slots);

        let answer = serve(&shared, routed_post()).await?;

        assert_eq!(answer.status, 502);
        assert_eq!(answer.code()?, "upstream_unavailable");
        for upstream in &dead {
            assert_eq!(
                upstream.connect_errors(),
                1,
                "{}: one attempt each, no third",
                upstream.config().identity()
            );
            assert_eq!(upstream.in_flight(), 0);
        }
        assert_eq!(held.upstream().connect_errors(), 0);
        assert_eq!(held.upstream().in_flight(), 1, "only the held slot");
        assert_never_dialed(&live, "the full upstream");
        assert_eq!(shared.requests(Outcome::UpstreamConnectFailed), 1);
        assert_eq!(shared.requests(Outcome::ShedQueueFull), 0);
        Ok(())
    })
}

// [A dead, B live], B ejected and A one failure from its own ejection: the request can only go to
// A, and its failure ejects the last Healthy upstream. Recorded before the retry pick, it puts the
// pool in fail-static, where B is a candidate again: the retry serves on B.
#[test]
fn the_attempt_that_ejects_the_last_healthy_retries_in_fail_static() -> TestResult {
    bounded_io(|| async {
        let refused = closed_port();
        let dead = refused.addr();
        let live = MiniUpstream::start(Behaviour::Respond200).await;
        let shared = shared_for(
            &format!("\"http://{dead}\", \"http://{}\"", live.addr()),
            4,
            "",
        )?;
        let pool = PoolRef::of(&shared, 0);
        let (a, b) = (nth(&pool, 0), nth(&pool, 1));
        for _ in 0..3 {
            fail_connect(pool.try_pick_excluding(a))?;
        }
        assert_eq!(b.state(), State::Ejected);
        for _ in 0..2 {
            fail_connect(pool.try_pick_excluding(b))?;
        }
        assert_eq!(a.state(), State::Healthy, "two failures do not eject");

        let answer = serve(&shared, routed_post()).await?;

        assert_eq!(answer.status, 200, "the retry runs in fail-static");
        assert_eq!(a.state(), State::Ejected, "the third failure ejects A");
        assert_eq!(live.accepted(), 1, "the retry went to B");
        assert_eq!(a.in_flight() + b.in_flight(), 0);
        Ok(())
    })
}

// A connect that succeeds resets the series of remote failures: two failures, a request served,
// then one more failure leave the upstream Healthy.
#[test]
fn a_served_request_resets_the_connect_series() -> TestResult {
    bounded_io(|| async {
        let live = MiniUpstream::start(Behaviour::Respond200).await;
        let shared = shared_for(&format!("\"http://{}\"", live.addr()), 4, "")?;
        let pool = PoolRef::of(&shared, 0);
        let only = nth(&pool, 0);
        for _ in 0..2 {
            fail_connect(pool.admit_slot().await)?;
        }

        let answer = serve(&shared, routed_post()).await?;
        assert_eq!(answer.status, 200);
        fail_connect(pool.admit_slot().await)?;

        assert_eq!(
            only.state(),
            State::Healthy,
            "two, a success, one: no ejection"
        );
        assert_eq!(only.connect_errors(), 3);
        Ok(())
    })
}

/// Wait for a lookup permit, longer than `TTFT` below.
const LOOKUP_WAIT: Duration = Duration::from_millis(700);

/// The head deadline of a streaming request, shorter than the wait for the lookup.
const TTFT: &str = "400ms";

// [A by name, B live by IP]: with a slot held on B the request goes to A, waits for a lookup permit
// longer than `ttft`, fails to connect and is retried on B. `ttft` counts from after the connect
// and its retry, so the time spent connecting does not time the request out.
#[test]
fn ttft_counts_from_after_the_connect_and_its_retry() -> TestResult {
    bounded_io(|| async {
        let refused = closed_port();
        let dead = refused.addr();
        let live = MiniUpstream::start(Behaviour::Respond200).await;
        let shared = shared_for(
            &format!(
                "\"http://localhost:{}\", \"http://{}\"",
                dead.port(),
                live.addr()
            ),
            2,
            &format!("ttft = \"{TTFT}\"\nconnect = \"5s\"\n"),
        )?;
        let pool = PoolRef::of(&shared, 0);
        let (a, b) = (nth(&pool, 0), nth(&pool, 1));
        let _held_on_b = pool
            .try_pick_excluding(a)
            .map_err(|error| format!("pick: {error}"))?;
        let permits = hold_every_permit(&shared)?;
        let release = async move {
            tokio::time::sleep(LOOKUP_WAIT).await;
            drop(permits);
        };

        let (answer, ()) = tokio::join!(serve(&shared, streaming_post()), release);

        let answer = answer?;
        assert_eq!(
            answer.status, 200,
            "the wait to connect is not part of ttft"
        );
        assert_eq!(a.connect_errors(), 1, "the first attempt went to A");
        assert_eq!(b.connect_errors(), 0);
        assert_eq!(live.accepted(), 1, "the retry went to B");
        Ok(())
    })
}
