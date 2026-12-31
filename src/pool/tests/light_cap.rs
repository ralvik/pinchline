//! The light-request cap of `Pool::pick_light` ([`LIGHT_CAP`] per upstream), and the identity of
//! the upstreams `Pool::new` builds.

use std::sync::Arc;

use super::{QUICK, TestResult, pool_from, upstream, within};
use crate::pool::{Error, LIGHT_CAP, LightGuard, Pool};

/// A pool named `main` with one upstream per port.
fn pool_of(ports: &[u16]) -> Result<Pool, Box<dyn std::error::Error>> {
    let urls: Vec<String> = ports
        .iter()
        .map(|port| format!("http://127.0.0.1:{port}"))
        .collect();
    let urls: Vec<&str> = urls.iter().map(String::as_str).collect();
    pool_at(&urls)
}

/// A pool named `main` with one upstream per URL in `urls`, parsed the way a config file is.
fn pool_at(urls: &[&str]) -> Result<Pool, Box<dyn std::error::Error>> {
    pool_from(urls, "max_in_flight = 4\n")
}

/// Runs `body` under [`within`]: a pick that never finds room loops without end, and must fail
/// the test instead of hanging the suite.
fn bounded(body: impl FnOnce() -> TestResult + Send + 'static) -> TestResult {
    within(QUICK, move || body().map_err(|error| error.to_string()))?;
    Ok(())
}

fn take(pool: &Pool, guards: &mut Vec<LightGuard>, count: u32) -> TestResult {
    for taken in 0..count {
        guards.push(
            pool.pick_light()
                .map_err(|error| format!("guard {} refused: {error}", taken + 1))?,
        );
    }
    Ok(())
}

#[test]
fn pick_light_grants_guards_up_to_the_cap_on_one_upstream() -> TestResult {
    bounded(|| {
        let pool = pool_of(&[8001])?;
        let mut guards = Vec::new();

        take(&pool, &mut guards, LIGHT_CAP)?;

        assert_eq!(guards.len(), LIGHT_CAP as usize);
        assert_eq!(upstream(&pool, 0).light_in_flight(), LIGHT_CAP);
        for guard in &guards {
            assert!(
                Arc::ptr_eq(guard.upstream(), upstream(&pool, 0)),
                "every guard is on the same upstream"
            );
        }
        Ok(())
    })
}

#[test]
fn the_thirty_third_light_request_reaches_the_cap() -> TestResult {
    bounded(|| {
        let pool = pool_of(&[8001])?;
        let mut guards = Vec::new();
        take(&pool, &mut guards, LIGHT_CAP)?;

        let refused = pool.pick_light();

        assert!(
            matches!(refused, Err(Error::LightCap)),
            "the 33rd must be refused, got {refused:?}"
        );
        assert_eq!(
            upstream(&pool, 0).light_in_flight(),
            LIGHT_CAP,
            "a refusal takes no unit"
        );
        Ok(())
    })
}

#[test]
fn dropping_a_guard_frees_one_place() -> TestResult {
    bounded(|| {
        let pool = pool_of(&[8001])?;
        let mut guards = Vec::new();
        take(&pool, &mut guards, LIGHT_CAP)?;
        assert!(matches!(pool.pick_light(), Err(Error::LightCap)));

        drop(guards.pop());

        assert_eq!(upstream(&pool, 0).light_in_flight(), LIGHT_CAP - 1);
        let again = pool.pick_light();
        assert!(again.is_ok(), "the freed place is usable: {again:?}");
        assert!(
            matches!(pool.pick_light(), Err(Error::LightCap)),
            "and only that one"
        );
        Ok(())
    })
}

#[test]
fn the_count_returns_to_zero_when_every_guard_is_dropped() -> TestResult {
    bounded(|| {
        let pool = pool_of(&[8001])?;
        assert_eq!(upstream(&pool, 0).light_in_flight(), 0);
        let mut guards = Vec::new();
        take(&pool, &mut guards, LIGHT_CAP)?;

        // Dropped in a different order than taken, as requests end in any order.
        while guards.len() > 1 {
            drop(guards.swap_remove(guards.len() / 2));
        }
        drop(guards);

        assert_eq!(upstream(&pool, 0).light_in_flight(), 0);
        let mut again = Vec::new();
        take(&pool, &mut again, LIGHT_CAP)?;
        Ok(())
    })
}

#[test]
fn a_guard_counts_one_unit_and_releases_it_alone() -> TestResult {
    bounded(|| {
        let pool = pool_of(&[8001])?;
        let first = pool.pick_light()?;
        let second = pool.pick_light()?;
        assert_eq!(upstream(&pool, 0).light_in_flight(), 2);

        drop(first);
        assert_eq!(upstream(&pool, 0).light_in_flight(), 1);
        drop(second);
        assert_eq!(upstream(&pool, 0).light_in_flight(), 0);
        Ok(())
    })
}

#[test]
fn upstreams_keep_the_configured_order() -> TestResult {
    bounded(|| {
        let pool = pool_of(&[8003, 8001, 8002])?;

        let order: Vec<&str> = (0..3)
            .map(|index| upstream(&pool, index).config().identity().as_str())
            .collect();
        assert_eq!(
            order,
            ["127.0.0.1:8003", "127.0.0.1:8001", "127.0.0.1:8002"]
        );
        Ok(())
    })
}

#[test]
fn the_host_and_the_config_of_an_upstream_name_the_same_engine() -> TestResult {
    bounded(|| {
        let pool = pool_of(&[8001])?;
        let upstream = upstream(&pool, 0);

        assert_eq!(upstream.host(), "127.0.0.1:8001");
        assert_eq!(upstream.config().identity().as_str(), "127.0.0.1:8001");
        Ok(())
    })
}

// A valid identity must never make `Pool::new` panic: a configuration is a runtime condition, so
// whatever validation accepts has to be a valid `Host` too.
#[test]
fn valid_but_unusual_upstream_identities_build_a_pool_whose_host_is_the_identity() -> TestResult {
    let long_name = [63, 63, 63, 61].map(|len| "a".repeat(len)).join(".");
    assert_eq!(long_name.len(), 253, "the longest valid DNS name");
    let long_url = format!("http://{long_name}:8001");
    let cases = [
        "http://[::1]:8001",
        "http://a_b.c:80",
        long_url.as_str(),
        "http://[0:0:0:0:0:0:0:1]:8001",
    ];

    for url in cases {
        let pool = pool_at(&[url])?;
        let upstream = upstream(&pool, 0);
        assert_eq!(
            upstream.host(),
            upstream.config().identity().as_str(),
            "{url}: the host is the identity"
        );
    }
    let loopback = pool_at(&["http://[0:0:0:0:0:0:0:1]:8001"])?;
    assert_eq!(
        upstream(&loopback, 0).host(),
        "[::1]:8001",
        "the long spelling of the loopback has the canonical identity"
    );
    Ok(())
}

#[test]
fn with_two_upstreams_light_requests_fill_both_caps_before_a_refusal() -> TestResult {
    bounded(|| {
        let pool = pool_of(&[8001, 8002])?;
        let mut guards = Vec::new();

        take(&pool, &mut guards, 2 * LIGHT_CAP)?;

        for index in 0..2 {
            assert_eq!(
                upstream(&pool, index).light_in_flight(),
                LIGHT_CAP,
                "upstream {index} is at the cap: a full upstream is skipped, not refused"
            );
        }
        assert!(
            matches!(pool.pick_light(), Err(Error::LightCap)),
            "refused only once every upstream is at the cap"
        );
        Ok(())
    })
}

#[test]
fn with_two_idle_upstreams_light_requests_alternate() -> TestResult {
    bounded(|| {
        let pool = pool_of(&[8001, 8002])?;
        let mut guards = Vec::new();

        take(&pool, &mut guards, 4)?;

        // Lights hold no slot, so both upstreams tie on `in_flight` and the rotation decides.
        for index in 0..2 {
            assert_eq!(
                upstream(&pool, index).light_in_flight(),
                2,
                "upstream {index}"
            );
        }
        Ok(())
    })
}

#[test]
fn two_pools_count_their_light_requests_apart() -> TestResult {
    bounded(|| {
        let a = pool_of(&[8001])?;
        let b = pool_of(&[8002])?;
        let mut guards = Vec::new();
        take(&a, &mut guards, LIGHT_CAP)?;

        assert!(matches!(a.pick_light(), Err(Error::LightCap)));
        assert!(b.pick_light().is_ok(), "the cap is per upstream");
        Ok(())
    })
}
