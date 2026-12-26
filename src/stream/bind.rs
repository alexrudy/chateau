//! Bind address format parsing and interpretation
//!
//! An address starts with a protocol:
//! - `ip/` for IP addresses
//! - `if/` for network interfaces
//! - `unix/` for unix domain sockets
//! - `duplex/` for in-memory duplex streams
//! - `systemd/` for sockets passed by systemd socket activation
//!
//! The rest of the address depends on the protocol:
//! - `ip/127.0.0.1:3000` or `ip/[::1]:3000`.
//! - `if/eth0:3000`
//! - `unix//path/to/socket.sock`. Everything after `unix/` is the path, including any `?`.
//! - `duplex/`, which parses but can't be bound. Use `stream::duplex::pair` instead,
//!   which also returns the client. Requires the `duplex` feature.
//! - `systemd/web`, where `web` is the `FileDescriptorName=` of a `.socket` unit, or the
//!   name of the unit if it isn't set. `systemd/web:1` chooses the second of several
//!   sockets with that name. TCP and unix stream sockets are supported, and each socket
//!   can only be bound once. The unit must not use `Accept=yes`.
//!
//! `if/` addresses accept options, written as a query string following a `?`:
//! - `version=V4` or `version=V6` restricts the IP version.
//! - `scope=global`, `scope=private`, `scope=link-local` or `scope=loopback` restricts the
//!   kind of address. See [`AddressScope`].
//! - `global` is shorthand for `scope=global`.
//!
//! For example, `if/eth0:3000?global&version=V4`. Unknown and repeated options are errors.
//!
//! An interface usually has several addresses, but only one is bound. Among the addresses
//! which match the options, the widest scope is preferred (global, then private, loopback,
//! and link-local), then IPv6 over IPv4, then the order in which the operating system lists
//! them. The operating system doesn't report which IPv6 addresses are temporary, so a
//! temporary address can be chosen.
//!
//! ```no_run
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! use chateau::stream::bind::BindAddr;
//!
//! let addr: BindAddr = "ip/127.0.0.1:0".parse()?;
//! let listener = addr.bind().await?;
//! println!("listening on {}", listener.local_addr()?);
//! # Ok(())
//! # }
//! ```

use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;

#[cfg(feature = "duplex")]
use crate::info::DuplexAddr;
use crate::info::ip::IpVersion;

use super::unix::UnixAddr;

mod interface;
mod listener;
mod systemd;
mod unix;

pub use self::interface::AddressScope;
pub use self::listener::{BindError, BindListener, BindStream, BindStreamAddr};
pub use self::systemd::SystemdAddr;
pub use self::unix::BindUnixListener;

/// An address on a named network interface.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct InterfaceAddr {
    /// The name of the interface.
    pub name: String,

    /// The port number.
    pub port: u16,

    /// (optional) The IP version.
    pub version: Option<IpVersion>,

    /// (optional) The kind of address to require.
    pub scope: Option<AddressScope>,
}

impl InterfaceAddr {
    /// An address on the named interface, with no restrictions on which address is used.
    pub fn new(name: impl Into<String>, port: u16) -> Self {
        Self {
            name: name.into(),
            port,
            version: None,
            scope: None,
        }
    }
}

impl fmt::Display for InterfaceAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.name, self.port)?;
        let mut separator = '?';
        if let Some(scope) = self.scope {
            write!(f, "{separator}scope={scope}")?;
            separator = '&';
        }
        if let Some(version) = self.version {
            let version = match version {
                IpVersion::V4 => "V4",
                IpVersion::V6 => "V6",
            };
            write!(f, "{separator}version={version}")?;
        }
        Ok(())
    }
}

/// A parsed bind address.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum BindAddr {
    /// An IP address.
    Ip(SocketAddr),

    /// An interface address.
    If(InterfaceAddr),

    /// A unix address.
    Unix(UnixAddr),

    /// A socket passed by systemd.
    Systemd(SystemdAddr),

    /// A duplex address.
    #[cfg(feature = "duplex")]
    Duplex(DuplexAddr),
}

impl fmt::Display for BindAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BindAddr::Ip(addr) => write!(f, "ip/{addr}"),
            BindAddr::If(addr) => write!(f, "if/{addr}"),
            BindAddr::Systemd(addr) => write!(f, "systemd/{addr}"),
            BindAddr::Unix(addr) => match addr.path() {
                Some(path) => write!(f, "unix/{}", path.display()),
                None => f.write_str("unix/"),
            },
            #[cfg(feature = "duplex")]
            BindAddr::Duplex(_) => f.write_str("duplex/"),
        }
    }
}

/// An error parsing a [`BindAddr`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ParseBindAddrError {
    /// There was no `/` following the protocol.
    #[error("bind address must start with a protocol, such as `ip/`")]
    MissingProtocol,

    /// The protocol isn't known, or its feature isn't enabled.
    #[error("unsupported bind protocol `{0}`")]
    UnsupportedProtocol(String),

    /// The part following the protocol couldn't be understood.
    #[error("invalid bind address `{0}`")]
    InvalidAddress(String),

    /// An option isn't known.
    #[error("unknown bind option `{0}`")]
    UnknownOption(String),

    /// An option was given more than once.
    #[error("bind option `{0}` given more than once")]
    RepeatedOption(&'static str),

    /// An option has a value which isn't allowed.
    #[error("invalid value `{value}` for bind option `{option}`")]
    InvalidValue {
        /// The name of the option.
        option: &'static str,
        /// The value which was given.
        value: String,
    },
}

impl FromStr for BindAddr {
    type Err = ParseBindAddrError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (protocol, rest) = s
            .split_once('/')
            .ok_or(ParseBindAddrError::MissingProtocol)?;
        let invalid = || ParseBindAddrError::InvalidAddress(rest.to_owned());

        match protocol {
            "ip" => rest.parse().map(BindAddr::Ip).map_err(|_| invalid()),
            "if" => parse_interface(rest).map(BindAddr::If),
            "unix" if !rest.is_empty() => {
                Ok(BindAddr::Unix(UnixAddr::from_pathbuf(PathBuf::from(rest))))
            }
            "unix" => Err(invalid()),
            "systemd" => SystemdAddr::parse(rest)
                .map(BindAddr::Systemd)
                .ok_or_else(invalid),
            #[cfg(feature = "duplex")]
            "duplex" if rest.is_empty() => Ok(BindAddr::Duplex(DuplexAddr::new())),
            #[cfg(feature = "duplex")]
            "duplex" => Err(invalid()),
            _ => Err(ParseBindAddrError::UnsupportedProtocol(protocol.to_owned())),
        }
    }
}

fn parse_interface(rest: &str) -> Result<InterfaceAddr, ParseBindAddrError> {
    let (address, options) = match rest.split_once('?') {
        Some((address, options)) => (address, Some(options)),
        None => (rest, None),
    };

    // Split at the last `:`, as interface names such as `eth0:1` may contain one.
    let mut interface = address
        .rsplit_once(':')
        .filter(|(name, _)| !name.is_empty())
        .and_then(|(name, port)| Some(InterfaceAddr::new(name, port.parse().ok()?)))
        .ok_or_else(|| ParseBindAddrError::InvalidAddress(rest.to_owned()))?;

    for option in options.into_iter().flat_map(|options| options.split('&')) {
        let (key, value) = match option.split_once('=') {
            Some((key, value)) => (key, Some(value)),
            None => (option, None),
        };

        match (key, value) {
            ("version", Some(value)) => {
                let version = match value {
                    "V4" | "v4" => IpVersion::V4,
                    "V6" | "v6" => IpVersion::V6,
                    _ => return Err(invalid_value("version", value)),
                };
                if interface.version.replace(version).is_some() {
                    return Err(ParseBindAddrError::RepeatedOption("version"));
                }
            }
            ("scope", Some(value)) => {
                let scope =
                    AddressScope::from_name(value).ok_or_else(|| invalid_value("scope", value))?;
                if interface.scope.replace(scope).is_some() {
                    return Err(ParseBindAddrError::RepeatedOption("scope"));
                }
            }
            ("global", None) => {
                if interface.scope.replace(AddressScope::Global).is_some() {
                    return Err(ParseBindAddrError::RepeatedOption("scope"));
                }
            }
            _ => return Err(ParseBindAddrError::UnknownOption(option.to_owned())),
        }
    }

    Ok(interface)
}

fn invalid_value(option: &'static str, value: &str) -> ParseBindAddrError {
    ParseBindAddrError::InvalidValue {
        option,
        value: value.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use static_assertions::assert_impl_all;

    assert_impl_all!(BindAddr: Send, Sync, Clone, std::hash::Hash, FromStr);

    fn parse(s: &str) -> Result<BindAddr, ParseBindAddrError> {
        s.parse()
    }

    #[test]
    fn parse_ip_addresses() {
        for (input, expected) in [
            ("ip/127.0.0.1:3000", "127.0.0.1:3000"),
            ("ip/[::1]:3000", "[::1]:3000"),
        ] {
            let expected = BindAddr::Ip(expected.parse().unwrap());
            assert_eq!(parse(input), Ok(expected), "{input}");
        }
    }

    #[test]
    fn parse_interface_options() {
        let mut expected = InterfaceAddr::new("eth0:1", 3000);
        expected.version = Some(IpVersion::V4);
        expected.scope = Some(AddressScope::Global);

        assert_eq!(
            parse("if/eth0:1:3000?global&version=V4"),
            Ok(BindAddr::If(expected))
        );
    }

    #[test]
    fn parse_unix_path_keeps_question_mark() {
        let expected = UnixAddr::from_pathbuf("/run/app?.sock".into());
        assert_eq!(parse("unix//run/app?.sock"), Ok(BindAddr::Unix(expected)));
    }

    #[test]
    fn display_round_trips() {
        for input in [
            "ip/127.0.0.1:3000",
            "ip/[::1]:3000",
            "if/eth0:3000",
            "if/eth0:3000?scope=link-local&version=V6",
            "if/eth0:3000?version=V4",
            "unix//run/app.sock",
            "unix/relative.sock",
            "systemd/app.socket",
            "systemd/web:1",
        ] {
            assert_eq!(parse(input).unwrap().to_string(), input);
        }
    }

    #[cfg(feature = "duplex")]
    #[test]
    fn parse_duplex() {
        assert_eq!(parse("duplex/"), Ok(BindAddr::Duplex(DuplexAddr::new())));
        assert_eq!(parse("duplex/").unwrap().to_string(), "duplex/");
        assert!(parse("duplex/name").is_err());
    }

    #[test]
    fn parse_errors() {
        use ParseBindAddrError::*;

        assert_eq!(parse("127.0.0.1:3000"), Err(MissingProtocol));
        assert_eq!(parse("tcp/:1"), Err(UnsupportedProtocol("tcp".into())));
        for input in [
            "ip/:3000",
            "ip/localhost:3000",
            "ip/0:3000",
            "ip/127.0.0.1",
            "if/eth0",
            "if/:3000",
            "if/eth0:port",
            "unix/",
            "systemd/",
            "systemd/:1",
            "systemd/web:first",
            "systemd/web:1:2",
        ] {
            assert!(matches!(parse(input), Err(InvalidAddress(_))), "{input}");
        }
        assert_eq!(
            parse("if/eth0:1?verion=V4"),
            Err(UnknownOption("verion=V4".into()))
        );
        assert_eq!(
            parse("if/eth0:1?global=true"),
            Err(UnknownOption("global=true".into()))
        );
        assert_eq!(parse("if/eth0:1?"), Err(UnknownOption("".into())));
        assert_eq!(
            parse("if/eth0:1?version=V4&version=V4"),
            Err(RepeatedOption("version"))
        );
        assert_eq!(
            parse("if/eth0:1?global&scope=private"),
            Err(RepeatedOption("scope"))
        );
        assert_eq!(
            parse("if/eth0:1?scope=public"),
            Err(invalid_value("scope", "public"))
        );
        assert_eq!(
            parse("if/eth0:1?version=4"),
            Err(invalid_value("version", "4"))
        );
    }
}
