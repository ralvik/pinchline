//! A loopback port that refuses connects, shared by the unit tests and the integration tests.
//!
//! The integration tests include this file by path, so it must not use the crate.

use std::io;
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};

use socket2::{Domain, Socket, Type};

/// A loopback port that refuses every connect for as long as this lives.
///
/// The port is the local end of an established connection: bound, so a bind of port 0 is not
/// given it, and not listening, so a SYN to it is reset. A socket that is only bound does not
/// do: macOS drops the SYN instead of resetting it, and the dial hangs.
#[derive(Debug)]
#[must_use = "the port refuses connects only while the guard lives"]
pub struct ClosedPort {
    addr: SocketAddr,
    _held: Socket,
    _peer: TcpStream,
}

impl ClosedPort {
    /// The address that refuses.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }
}

/// Reserves a [`ClosedPort`].
///
/// # Errors
///
/// Fails when loopback cannot be bound, connected or accepted.
pub fn closed_port() -> io::Result<ClosedPort> {
    let loopback = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let listener = TcpListener::bind(loopback)?;
    let held = Socket::new(Domain::IPV4, Type::STREAM, None)?;
    // Bound before connecting: a port assigned by `connect` alone can be shared with other
    // connections, including one that dials this very port.
    held.bind(&loopback.into())?;
    held.connect(&listener.local_addr()?.into())?;
    // The remote address of the accepted end is the held port.
    let (peer, addr) = listener.accept()?;
    Ok(ClosedPort {
        addr,
        _held: held,
        _peer: peer,
    })
}
