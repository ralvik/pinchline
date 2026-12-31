//! The decision the panic hook takes on each panic.

use super::{PanicAction, panic_action};

#[test]
fn panic_action_requests_shutdown_then_exits() {
    // The first panic asks for a drain; the argument counts the panics before it.
    assert_eq!(panic_action(0), PanicAction::RequestShutdown);
    // A panic while the drain runs leaves no time to drain again.
    assert_eq!(panic_action(1), PanicAction::Exit);
    assert_eq!(panic_action(2), PanicAction::Exit);
    assert_eq!(panic_action(usize::MAX), PanicAction::Exit);
}
