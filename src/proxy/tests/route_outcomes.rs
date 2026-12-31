// The reply and the outcome of every refusal of routing: a request cut by the stopping runtime is a
// shutdown, every other refusal is the client's.

use crate::metrics::Outcome;
use crate::proxy::Error;
use crate::reply;

#[test]
fn a_request_cut_by_the_stopping_runtime_is_recorded_as_shutdown() {
    assert_eq!(
        Error::Shutdown.rejection(),
        (reply::Error::ServerShutdown, Outcome::Shutdown)
    );
}

#[test]
fn the_other_routing_refusals_are_recorded_as_rejected() {
    for (error, reply) in [
        (Error::InvalidJson, reply::Error::InvalidJson),
        (Error::ModelNotFound, reply::Error::ModelNotFound),
        (Error::NoRoute, reply::Error::NoRoute),
    ] {
        assert_eq!(error.rejection(), (reply, Outcome::Rejected), "{error:?}");
    }
}
