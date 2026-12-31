// The trial of a probation through `forward`: the verdict of a failure before the response head,
// given by `forward` itself, and readmission through a trial that passes. The stream tests start
// with the head already received and cannot reach these branches. One upstream per pool, so after
// the ejection the pool is fail-static and the pick does not depend on the rotation. Real loopback
// sockets, so the clock is never paused.

use std::sync::Arc;

use super::{TestResult, bounded_io, serve, streaming_post};
use crate::pool::{Reason, State, Upstream};
use crate::state::Shared;
use crate::test_support::{Behaviour, MiniUpstream, PoolRef, RESPOND_200_BODY, one_pool_config};
use crate::upstream::ConnectError;

/// A pool `main` of the one `upstream`, with `ttft` of 200 ms as `tests/timeouts.rs` uses.
pub(super) fn shared_for(
    upstream: &MiniUpstream,
) -> Result<Arc<Shared>, Box<dyn std::error::Error>> {
    let config = one_pool_config(
        "\"m\"",
        &format!("\"http://{}\"", upstream.addr()),
        "max_in_flight = 4",
        "default_pool = \"main\"\n[timeouts]\nttft = \"200ms\"",
    )?;
    Ok(Arc::new(Shared::new(&config)))
}

/// Ejects the only upstream of `shared` with three remote connect failures, then promotes it
/// past its cooldown through the real compare-and-swap: it is in probation, its trial free.
pub(super) async fn into_probation(
    shared: &Shared,
) -> Result<Arc<Upstream>, Box<dyn std::error::Error>> {
    let pool = PoolRef::of(shared, 0);
    let upstream = Arc::clone(&pool.upstreams()[0]);
    for _ in 0..3 {
        // `admit` connects nowhere: only the record moves the health word.
        let mut slot = pool
            .admit_slot()
            .await
            .map_err(|error| format!("admit: {error}"))?;
        slot.record_connect(Err(&ConnectError::Connect));
    }
    assert_eq!(upstream.state(), State::Ejected);
    assert!(pool.state().fail_static());
    // The test pool runs `off`, where a promotion unlocks the trial at once.
    upstream.promote_for_test(u64::MAX, true);
    assert_eq!(upstream.state(), State::Probation);
    Ok(upstream)
}

// The branch `Ok(Err(_))` of `race_head` in `forward`: the upstream accepts and closes before
// any head, which fails the trial and ejects again for reason `trial`.
#[test]
fn trial_fails_when_upstream_closes_before_the_head() -> TestResult {
    bounded_io(|| async {
        let mini = MiniUpstream::start(Behaviour::Close).await;
        let shared = shared_for(&mini)?;
        let upstream = into_probation(&shared).await?;

        let answer = serve(&shared, streaming_post()).await?;

        assert_eq!(answer.status, 502, "an upstream that closes is a 502");
        assert_eq!(mini.accepted(), 1, "the trial reached the upstream");
        assert_eq!(
            upstream.state(),
            State::Ejected,
            "the failure is the trial's verdict, not a release"
        );
        assert_eq!(upstream.ejections(Reason::Trial), 1);
        assert_eq!(upstream.in_flight(), 0);
        Ok(())
    })
}

// The branch `Err(HeadStop::Timeout)` of `race_head` in `forward`: the upstream accepts and holds,
// `ttft` expires before the head, which fails the trial.
#[test]
fn trial_fails_when_the_head_deadline_expires_before_the_head() -> TestResult {
    bounded_io(|| async {
        let mini = MiniUpstream::start(Behaviour::Hold).await;
        let shared = shared_for(&mini)?;
        let upstream = into_probation(&shared).await?;

        let answer = serve(&shared, streaming_post()).await?;

        assert_eq!(answer.status, 504, "the head deadline is a 504");
        assert_eq!(answer.code()?, "upstream_timeout");
        assert_eq!(mini.accepted(), 1, "the trial reached the upstream");
        assert_eq!(
            upstream.state(),
            State::Ejected,
            "the expiry is the trial's verdict, not a release"
        );
        assert_eq!(upstream.ejections(Reason::Trial), 1);
        assert_eq!(upstream.in_flight(), 0);
        Ok(())
    })
}

// An ejected upstream is readmitted through a trial. The trial's first data chunk passes it:
// Healthy again, and the pool leaves fail-static.
#[test]
fn ejected_upstream_is_readmitted_through_a_trial() -> TestResult {
    bounded_io(|| async {
        let mini = MiniUpstream::start(Behaviour::Respond200).await;
        let shared = shared_for(&mini)?;
        let upstream = into_probation(&shared).await?;

        let answer = serve(&shared, streaming_post()).await?;

        assert_eq!(answer.status, 200);
        assert!(
            answer
                .body
                .windows(RESPOND_200_BODY.len())
                .any(|window| window == RESPOND_200_BODY),
            "the event is relayed: {:?}",
            String::from_utf8_lossy(&answer.body)
        );
        assert_eq!(mini.accepted(), 1);
        assert_eq!(upstream.state(), State::Healthy, "the trial passed");
        assert_eq!(upstream.ejections(Reason::Trial), 0);
        assert!(
            !PoolRef::of(&shared, 0).state().fail_static(),
            "the pool leaves fail-static"
        );
        assert_eq!(upstream.in_flight(), 0);
        Ok(())
    })
}

// In a single-upstream pool whose upstream is still Ejected (not promoted to probation),
// fail-static still serves a request on it; once the engine answers `200`, the progress restores
// `Healthy` and the pool leaves fail-static.
#[test]
fn ejected_upstream_serves_and_recovers_in_fail_static() -> TestResult {
    bounded_io(|| async {
        let mini = MiniUpstream::start(Behaviour::Respond200).await;
        let shared = shared_for(&mini)?;
        let pool = PoolRef::of(&shared, 0);
        let upstream = Arc::clone(&pool.upstreams()[0]);
        for _ in 0..3 {
            let mut slot = pool
                .admit_slot()
                .await
                .map_err(|error| format!("admit: {error}"))?;
            slot.record_connect(Err(&ConnectError::Connect));
        }
        assert_eq!(upstream.state(), State::Ejected);
        assert!(pool.state().fail_static());

        let answer = serve(&shared, streaming_post()).await?;

        assert_eq!(answer.status, 200);
        assert!(
            answer
                .body
                .windows(RESPOND_200_BODY.len())
                .any(|window| window == RESPOND_200_BODY),
            "the response is relayed in fail-static: {:?}",
            String::from_utf8_lossy(&answer.body)
        );
        assert_eq!(mini.accepted(), 1);
        assert_eq!(
            upstream.state(),
            State::Healthy,
            "progress in fail-static restores Healthy even without a trial"
        );
        assert!(
            !pool.state().fail_static(),
            "the pool leaves fail-static once its upstream is Healthy"
        );
        assert_eq!(upstream.in_flight(), 0);
        Ok(())
    })
}
