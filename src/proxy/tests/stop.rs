// The forced stop of the drain reaching a request that has no response head yet: while it
// connects, while it waits for the head as a trial, and before a light request picks its upstream.
// Every time the client gets `503 server_shutdown`, whatever the request held is given back, and
// the upstream is not blamed.

use std::net::Ipv4Addr;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::time::{Instant, timeout};

use super::trial::into_probation;
use super::{
    TestResult, bounded, bounded_io, hold_every_permit, light_get, routed_post, serve,
    streaming_post,
};
use crate::metrics::Outcome;
use crate::pool::{Error as PoolError, LIGHT_CAP, Reason, State, Upstream};
use crate::state::Shared;
use crate::test_support::{PoolRef, head_end, one_pool_config};

/// How long the test waits for the request to get where the stop must find it.
const REACHED_WITHIN: Duration = Duration::from_secs(10);

// A request that waits for a lookup permit is still connecting. The stop ends that wait at once:
// `connect` is 30 s, so only the stop can answer in the first second of the paused clock, and
// the answer is not the `503` of a shed lookup. No connect attempt finished, so nothing may be
// recorded against the upstream. The request is a trial, where one failure recorded by mistake
// ejects again: the upstream stays in probation and the next request can be its trial.
#[test]
fn stop_during_connect_answers_503_server_shutdown_without_a_connect_result() -> TestResult {
    bounded(|| async {
        let config = one_pool_config(
            "\"m\"",
            "\"http://localhost:8001\"",
            "max_in_flight = 4\nmax_queue_depth = 0",
            "default_pool = \"main\"\n\
             [timeouts]\nconnect = \"30s\"\nttft = \"60s\"\nrequest_total = \"60s\"",
        )?;
        let shared = Arc::new(Shared::new(&config));
        let upstream = into_probation(&shared).await?;
        let connect_errors_before = upstream.connect_errors();
        let ejections_before = upstream.ejections(Reason::Trial);
        // A host name takes a lookup permit, and none is free, so the connect can only wait.
        let permits = hold_every_permit(&shared)?;
        let started = Instant::now();

        let stop_after_request = async {
            // The slot is taken just before the connect begins, in the same poll of the request.
            timeout(REACHED_WITHIN, async {
                while upstream.in_flight() == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .map_err(|_elapsed| "the request never took its slot")?;
            shared.announce_stopping();
            Ok::<_, Box<dyn std::error::Error>>(())
        };
        let (answer, stop_result) = tokio::join!(serve(&shared, routed_post()), stop_after_request);
        stop_result?;
        let answer = answer?;

        assert_eq!(answer.status, 503);
        assert_eq!(answer.code()?, "server_shutdown");
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "the stop ended the connect, not its deadline: {:?}",
            started.elapsed()
        );
        // The response is dropped with the connection, so its outcome is recorded by now.
        assert_eq!(shared.requests(Outcome::Shutdown), 1);
        assert_eq!(shared.requests(Outcome::ShedQueueTimeout), 0);
        assert_eq!(shared.requests(Outcome::UpstreamConnectFailed), 0);
        assert_eq!(
            upstream.connect_errors(),
            connect_errors_before,
            "no connect result recorded"
        );
        assert_eq!(upstream.state(), State::Probation, "no verdict either way");
        assert_eq!(upstream.ejections(Reason::Trial), ejections_before);
        assert_eq!(upstream.in_flight(), 0, "the slot is given back");
        assert_eq!(
            shared.lookup_limit.available(),
            0,
            "the held permits are untouched"
        );
        assert_next_pick_gets_the_trial(&shared, &upstream);
        drop(permits);
        Ok(())
    })
}

// A trial that the stop finds waiting for its response head gives the trial back: the upstream
// stays in probation with nothing recorded against it, and the next request can be its trial.
// `ttft` is 5 s, so a stop that did not end the wait would show up as a `504` and a failed trial.
#[test]
fn trial_stopped_while_waiting_for_the_head_keeps_its_probation() -> TestResult {
    bounded_io(|| async {
        // An upstream that has read the whole request head and never answers it: from then on the
        // proxy can only be waiting for the response head.
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let addr = listener.local_addr()?;
        let (request_read, request_seen) = oneshot::channel::<()>();
        let silent = tokio::spawn(async move {
            let Ok((mut socket, _peer)) = listener.accept().await else {
                return;
            };
            let mut seen = Vec::new();
            let mut chunk = [0_u8; 1024];
            while head_end(&seen).is_none() {
                match socket.read(&mut chunk).await {
                    Ok(0) | Err(_) => return,
                    Ok(read) => seen.extend_from_slice(&chunk[..read]),
                }
            }
            let _ = request_read.send(());
            // Keeps the socket open until the test ends and the task is aborted.
            std::future::pending::<()>().await;
        });

        let config = one_pool_config(
            "\"m\"",
            &format!("\"http://{addr}\""),
            "max_in_flight = 4\nmax_queue_depth = 0",
            "default_pool = \"main\"\n[timeouts]\nttft = \"5s\"",
        )?;
        let shared = Arc::new(Shared::new(&config));
        let upstream = into_probation(&shared).await?;
        let ejections_before = upstream.ejections(Reason::Trial);

        let stop_after_request = async {
            timeout(REACHED_WITHIN, request_seen)
                .await
                .map_err(|_elapsed| "the upstream never received the request")??;
            shared.announce_stopping();
            Ok::<_, Box<dyn std::error::Error>>(())
        };
        let (answer, stop_result) =
            tokio::join!(serve(&shared, streaming_post()), stop_after_request);
        stop_result?;
        let answer = answer?;
        silent.abort();

        assert_eq!(answer.status, 503);
        assert_eq!(answer.code()?, "server_shutdown");
        assert_eq!(shared.requests(Outcome::Shutdown), 1);
        assert_eq!(shared.requests(Outcome::TtftTimeout), 0);
        assert_eq!(upstream.state(), State::Probation, "no verdict either way");
        assert_eq!(upstream.ejections(Reason::Trial), ejections_before);
        assert_eq!(upstream.in_flight(), 0, "the slot is given back");
        assert_next_pick_gets_the_trial(&shared, &upstream);
        Ok(())
    })
}

// A light request on a connection that is still open after the announcement is told of the
// shutdown, not of a cap it would have met: every light unit is taken, so a pick made before the
// stop is checked would shed it as `server_overloaded`.
#[test]
fn light_request_after_the_stop_answers_server_shutdown_even_at_the_light_cap() -> TestResult {
    bounded(|| async {
        let config = one_pool_config(
            "\"m\"",
            "\"http://127.0.0.1:8001\"",
            "max_in_flight = 4",
            "default_pool = \"main\"",
        )?;
        let shared = Arc::new(Shared::new(&config));
        let pool = PoolRef::of(&shared, 0);
        let held = (0..LIGHT_CAP)
            .map(|_| pool.pick_light())
            .collect::<Result<Vec<_>, _>>()?;
        assert!(
            matches!(pool.pick_light(), Err(PoolError::LightCap)),
            "no light unit is left"
        );
        shared.announce_stopping();

        let answer = serve(&shared, light_get()).await?;

        assert_eq!(answer.status, 503);
        assert_eq!(answer.code()?, "server_shutdown");
        assert_eq!(answer.retry_after.len(), 1, "{:?}", answer.retry_after);
        assert_eq!(shared.requests(Outcome::Shutdown), 1);
        assert_eq!(shared.requests(Outcome::ShedLightCap), 0);
        drop(held);
        Ok(())
    })
}

/// Asserts that the next pick of the first pool is handed the trial of `upstream`.
///
/// The pool must have no queue, so that a pick that finds the trial taken is refused at once.
fn assert_next_pick_gets_the_trial(shared: &Shared, upstream: &Arc<Upstream>) {
    let pool = PoolRef::of(shared, 0);
    let mut pick = std::pin::pin!(pool.admit_slot());
    match pick.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(Ok(slot)) => assert!(
            Arc::ptr_eq(slot.upstream(), upstream),
            "the trial is handed to the upstream again"
        ),
        Poll::Ready(Err(PoolError::QueueFull)) => panic!("the trial token was not given back"),
        other => panic!("a pool without a queue answers at once, got {other:?}"),
    }
}
