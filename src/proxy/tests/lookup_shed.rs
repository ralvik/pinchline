// A request whose connect step is shed by the lookup-permit queue answers 503 with `Retry-After`
// and the `shed_queue_timeout` outcome, not the 502 of a dead upstream, and is never retried.
// `handle` is driven through a hyper connection over an in-memory transport, because a
// `Request<Incoming>` only exists inside one. The lookup permits are reachable only in the crate,
// so these tests live here and not in `tests/`.

use std::sync::Arc;

use super::{
    TestResult, assert_never_dialed, bounded, bounded_io, hold_every_permit, light_get,
    one_slot_each, quiet_listener, routed_post, serve,
};
use crate::metrics::Outcome;
use crate::state::{LOOKUP_CAP, Shared};
use crate::test_support::{PoolRef, one_pool_config};

/// A pool `main` of `upstreams` whose lookups give up after 200 ms.
///
/// The head deadlines are short too: a request wrongly retried on a listener that never answers
/// ends within a second, as a failed assertion, instead of hanging the test.
fn shared_for(
    upstreams: &str,
    max_in_flight: u32,
) -> Result<Arc<Shared>, Box<dyn std::error::Error>> {
    let config = one_pool_config(
        "\"m\"",
        upstreams,
        &format!("max_in_flight = {max_in_flight}"),
        "default_pool = \"main\"\n\
         [timeouts]\nconnect = \"200ms\"\nttft = \"1s\"\nrequest_total = \"1s\"",
    )?;
    Ok(Arc::new(Shared::new(&config)))
}

// With every lookup permit held, an attempt for a named upstream queues until `connect` expires
// and is shed: 503 `server_overloaded` + `Retry-After`, outcome `shed_queue_timeout`, and not the
// `upstream_connect_failed` of a refused connection. No socket is opened, so the clock is paused.
#[test]
fn lookup_shed_answers_503_shed_queue_timeout() -> TestResult {
    bounded(|| async {
        // A host name, not an IP literal: only a name takes a lookup permit.
        let shared = shared_for("\"http://localhost:8001\"", 4)?;
        // `admit` connects nowhere: this only names the upstream for the checks below.
        let upstream = Arc::clone(one_slot_each(&PoolRef::of(&shared, 0), 1).await?[0].upstream());
        let permits = hold_every_permit(&shared)?;

        let answer = serve(&shared, routed_post()).await?;

        answer.assert_overloaded("a shed lookup is an overload, not a 502")?;
        let json: serde_json::Value = serde_json::from_slice(&answer.body)?;
        assert_eq!(json["error"]["type"], "server_error");
        // The connection is over, so the response is dropped and its timer has recorded. No polling
        // wait: on a paused clock it would spin without ever letting the timeout fire.
        assert_eq!(shared.requests(Outcome::ShedQueueTimeout), 1);
        assert_eq!(shared.requests(Outcome::UpstreamConnectFailed), 0);
        assert_eq!(upstream.in_flight(), 0, "the slot is given back");
        assert_eq!(
            shared.lookup_limit.available(),
            0,
            "the held permits are untouched"
        );
        drop(permits);
        assert_eq!(shared.lookup_limit.available(), LOOKUP_CAP);
        Ok(())
    })
}

// Upstream A by name, B an IP literal that listens, `max_in_flight = 2`. With a slot held on B,
// the request goes to A (the least loaded), is shed on the lookup and answers `503` at once: B,
// which has room and needs no lookup, is never dialed. With every upstream named, a wrong retry
// would also be shed; with B full, it would also be a `503` (`shed_queue_full`).
#[test]
fn lookup_shed_answers_503_without_retry() -> TestResult {
    bounded_io(|| async {
        let (b, b_addr) = quiet_listener()?;
        let shared = shared_for(
            &format!("\"http://localhost:8001\", \"http://{b_addr}\""),
            2,
        )?;
        let mut slots = one_slot_each(&PoolRef::of(&shared, 0), 2).await?;
        let a_at = slots
            .iter()
            .position(|slot| slot.upstream().config().identity().as_str() == "localhost:8001")
            .ok_or("one slot is on A")?;
        let a = Arc::clone(slots.swap_remove(a_at).upstream());
        let on_b = slots.pop().ok_or("the other slot is on B")?;
        let _permits = hold_every_permit(&shared)?;

        let answer = serve(&shared, routed_post()).await?;

        answer.assert_overloaded("routed lookup shed")?;
        assert_eq!(shared.requests(Outcome::ShedQueueTimeout), 1);
        assert_eq!(shared.requests(Outcome::UpstreamConnectFailed), 0);
        assert_eq!(shared.requests(Outcome::ShedQueueFull), 0);
        assert_eq!(
            a.connect_errors(),
            1,
            "a shed lookup counts as a connect error"
        );
        assert_eq!(on_b.upstream().connect_errors(), 0);
        assert_eq!(a.in_flight(), 0);
        assert_eq!(on_b.upstream().in_flight(), 1, "only the held slot");
        assert_never_dialed(&b, "B after a shed lookup");
        Ok(())
    })
}

// [dead IP, named upstream]: the first attempt fails on the dead one with `Connect`, the retry
// goes to the named one and is shed on the lookup. `LookupShed` keeps its precedence on the
// retry attempt: `503` + `Retry-After`, outcome `shed_queue_timeout`, not the `502` of two
// failed attempts.
#[test]
fn lookup_shed_on_the_retry_attempt_answers_503_not_502() -> TestResult {
    bounded_io(|| async {
        let refused = crate::test_support::closed_port();
        let dead = refused.addr();
        let shared = shared_for(&format!("\"http://{dead}\", \"http://localhost:8001\""), 2)?;
        // A slot held on the named upstream makes the dead one the least loaded.
        let mut slots = one_slot_each(&PoolRef::of(&shared, 0), 2).await?;
        let dead_at = slots
            .iter()
            .position(|slot| slot.upstream().config().identity().as_str() == dead.to_string())
            .ok_or("one slot is on the dead upstream")?;
        let dead_upstream = Arc::clone(slots.swap_remove(dead_at).upstream());
        let on_named = slots
            .pop()
            .ok_or("the other slot is on the named upstream")?;
        let _permits = hold_every_permit(&shared)?;

        let answer = serve(&shared, routed_post()).await?;

        answer.assert_overloaded("lookup shed on the retry")?;
        assert_eq!(shared.requests(Outcome::ShedQueueTimeout), 1);
        assert_eq!(shared.requests(Outcome::UpstreamConnectFailed), 0);
        assert_eq!(dead_upstream.connect_errors(), 1, "the first attempt");
        assert_eq!(
            on_named.upstream().connect_errors(),
            1,
            "the retry, shed on the lookup"
        );
        assert_eq!(dead_upstream.in_flight(), 0);
        assert_eq!(on_named.upstream().in_flight(), 1, "only the held slot");
        Ok(())
    })
}

// A light request shed on the lookup answers `503` + `Retry-After` with `shed_queue_timeout`,
// without a retry: B listens, has room for light requests and needs no lookup, and is never dialed.
// A slot held on B makes the named upstream the light request's choice, as it has the lowest
// `in_flight`.
#[test]
fn lookup_shed_on_a_light_request_answers_503() -> TestResult {
    bounded_io(|| async {
        let (b, b_addr) = quiet_listener()?;
        let shared = shared_for(
            &format!("\"http://localhost:8001\", \"http://{b_addr}\""),
            2,
        )?;
        let mut slots = one_slot_each(&PoolRef::of(&shared, 0), 2).await?;
        let named_at = slots
            .iter()
            .position(|slot| slot.upstream().config().identity().as_str() == "localhost:8001")
            .ok_or("one slot is on the named upstream")?;
        let named = Arc::clone(slots.swap_remove(named_at).upstream());
        let on_b = slots.pop().ok_or("the other slot is on B")?;
        let _permits = hold_every_permit(&shared)?;

        let answer = serve(&shared, light_get()).await?;

        answer.assert_overloaded("light lookup shed")?;
        assert_eq!(shared.requests(Outcome::ShedQueueTimeout), 1);
        assert_eq!(shared.requests(Outcome::UpstreamConnectFailed), 0);
        assert_eq!(shared.requests(Outcome::ShedLightCap), 0);
        assert_eq!(named.connect_errors(), 1);
        assert_eq!(on_b.upstream().connect_errors(), 0);
        assert_eq!(named.light_in_flight(), 0);
        assert_eq!(on_b.upstream().light_in_flight(), 0);
        assert_never_dialed(&b, "B after a shed light lookup");
        Ok(())
    })
}
