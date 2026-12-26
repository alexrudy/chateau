//! Bind address format parsing and interpretation
//!
//! It starts with a protocol:
//! - ip/ for IP Addresses
//! - if/ for IP interfaces
//! - unix/ for unix addresses
//! - duplex/ for in-memory duplex streams
//!
//! The next component is the address itself, and is defined by the format in question:
//! - ip/127.0.0.1:3000
//! - if/inet0:3000
//! - unix//path/to/socket.sock
//! - duplex/
//!
//! If the address accepts options, they are encoded as a URL query string following a ?:
//! - if/inet0:3000?global&verion=V4

use std::net::SocketAddr;

use crate::{info::DuplexAddr, info::ip::IpVersion};

use super::unix::UnixAddr;

///
#[derive(Debug, Clone)]
pub struct InterfaceAddr {
    /// The name of the interface.
    pub name: String,

    /// The port number.
    pub port: u16,

    /// (optional) The IP version.
    pub version: IpVersion,

    /// (optional) Whether to require that the address is global
    pub global: bool,
}

/// A parsed bind address.
#[derive(Debug, Clone)]
pub enum BindAddr {
    /// An IP address.
    Ip(SocketAddr),

    /// An interface address.
    If(InterfaceAddr),

    /// A unix address.
    Unix(UnixAddr),

    /// A duplex address.
    Duplex(DuplexAddr),
}
