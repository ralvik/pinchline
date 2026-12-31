//! Regression guards for what the proxy assumes of hyper, and for hyper limits it documents.
//!
//! These tests exercise `hyper`, `hyper-util` and `tokio` only, never `pinchline`: they pass from
//! the start and fail when a library upgrade changes a behaviour the proxy relies on. Every test
//! names the assumption it protects and the hyper source it was read from.
//!
//! Real loopback sockets, except for the `write_path` tests, the `early_response` test, the two
//! pipelined-request tests, and the two body-drop tests and the shutdown test of `buffers_bodies`,
//! which use in-memory transports; all but the first two kinds poll the connection by hand. One
//! current-thread runtime, time never paused, no sleeps. Every wait is an event under a generous
//! timeout that only tells "never" from "late". The exceptions are the two
//! `a1_*_disable_eof_detection` tests, which must watch for an event that must not happen and so
//! use a short observation window, calibrated by a control run.
//!
//! The server connections and the client drivers are polled from the test task itself; the
//! tests never spawn.

mod buffers_bodies;
mod client_driver;
mod early_response;
mod notify;
mod pipelining;
mod server_eof;
mod support;
mod timeouts;
mod write_path;
