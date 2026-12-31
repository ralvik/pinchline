//! The drain phase only moves forward.

use super::{A, started};
use crate::state::Phase;

/// A request to drain never moves a stopping proxy back to draining.
#[test]
fn a_drain_request_leaves_a_stopping_proxy_stopping() {
    let reloader = started(&[("p", &[A])]);
    let shared = reloader.shared();

    shared.begin_draining();
    assert_eq!(shared.phase.get(), Phase::Draining);
    shared.announce_stopping();
    shared.begin_draining();

    assert_eq!(shared.phase.get(), Phase::Stopping);
}
