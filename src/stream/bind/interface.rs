//! Choosing an address on a network interface.

use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV6};

use crate::info::ip::{IpVersion, IpVersionExt as _};

use super::InterfaceAddr;

/// How widely an IP address can be reached.
///
/// Some addresses, such as those reserved for documentation or multicast, have no scope.
/// They only match an interface address which doesn't ask for one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum AddressScope {
    /// A publicly routable unicast address.
    Global,

    /// A private IPv4 address (including the shared range `100.64.0.0/10`),
    /// or a unique local IPv6 address (`fc00::/7`).
    Private,

    /// An address only reachable on the local link.
    LinkLocal,

    /// An address only reachable from this host.
    Loopback,
}

impl AddressScope {
    /// The scope of an IP address, if it has one.
    pub fn of(ip: IpAddr) -> Option<Self> {
        match ip {
            IpAddr::V4(ip) => Self::of_v4(ip),
            IpAddr::V6(ip) => Self::of_v6(ip),
        }
    }

    fn of_v4(ip: Ipv4Addr) -> Option<Self> {
        let [a, b, c, _] = ip.octets();

        if ip.is_loopback() {
            Some(Self::Loopback)
        } else if ip.is_link_local() {
            Some(Self::LinkLocal)
        } else if ip.is_private() || (a == 100 && (64..128).contains(&b)) {
            Some(Self::Private)
        } else if a == 0
            || a >= 224 // multicast, reserved and broadcast
            || ip.is_documentation()
            || (a == 192 && b == 0 && c == 0) // protocol assignments
            || (a == 198 && (b == 18 || b == 19))
        // benchmarking
        {
            None
        } else {
            Some(Self::Global)
        }
    }

    fn of_v6(ip: Ipv6Addr) -> Option<Self> {
        let [first, second, ..] = ip.segments();

        if ip.is_loopback() {
            Some(Self::Loopback)
        } else if ip.is_unicast_link_local() {
            Some(Self::LinkLocal)
        } else if ip.is_unique_local() {
            Some(Self::Private)
        } else if (first & 0xe000) != 0x2000 // outside of global unicast, 2000::/3
            || (first == 0x2001 && second == 0x0db8) // documentation
            || (first == 0x3fff && second < 0x1000)
        // documentation
        {
            None
        } else {
            Some(Self::Global)
        }
    }

    pub(super) fn from_name(name: &str) -> Option<Self> {
        match name {
            "global" => Some(Self::Global),
            "private" => Some(Self::Private),
            "link-local" => Some(Self::LinkLocal),
            "loopback" => Some(Self::Loopback),
            _ => None,
        }
    }
}

impl fmt::Display for AddressScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Global => "global",
            Self::Private => "private",
            Self::LinkLocal => "link-local",
            Self::Loopback => "loopback",
        })
    }
}

/// An address assigned to an interface.
struct Candidate {
    ip: IpAddr,
    index: Option<u32>,
}

/// Find the socket address to bind for an interface address, if any address matches.
pub(super) fn resolve(address: &InterfaceAddr) -> io::Result<Option<SocketAddr>> {
    let candidates = if_addrs::get_if_addrs()?
        .into_iter()
        .filter(|interface| interface.name == address.name)
        .map(|interface| Candidate {
            ip: interface.ip(),
            index: interface.index,
        });

    Ok(select(address, candidates))
}

fn select(
    address: &InterfaceAddr,
    candidates: impl Iterator<Item = Candidate>,
) -> Option<SocketAddr> {
    candidates
        .filter(|c| address.version.is_none_or(|v| c.ip.version() == v))
        .filter(|c| {
            address
                .scope
                .is_none_or(|s| AddressScope::of(c.ip) == Some(s))
        })
        // `min_by_key` returns the first of equal candidates, keeping the OS order.
        .min_by_key(|c| {
            let scope = match AddressScope::of(c.ip) {
                Some(AddressScope::Global) => 0,
                Some(AddressScope::Private) => 1,
                Some(AddressScope::Loopback) => 2,
                Some(AddressScope::LinkLocal) => 3,
                None => 4,
            };
            (scope, c.ip.version() == IpVersion::V4)
        })
        .map(|c| match c.ip {
            // Link-local IPv6 addresses are ambiguous without the interface index.
            IpAddr::V6(ip) if ip.is_unicast_link_local() => {
                SocketAddrV6::new(ip, address.port, 0, c.index.unwrap_or(0)).into()
            }
            ip => SocketAddr::new(ip, address.port),
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn choose(options: &str, ips: &[&str]) -> Option<String> {
        let address = match format!("if/test0:80{options}").parse().unwrap() {
            super::super::BindAddr::If(address) => address,
            other => panic!("unexpected {other:?}"),
        };
        let candidates = ips.iter().map(|ip| Candidate {
            ip: ip.parse().unwrap(),
            index: Some(7),
        });
        select(&address, candidates).map(|addr| addr.to_string())
    }

    #[test]
    fn scopes() {
        use AddressScope::*;

        for (ip, scope) in [
            ("8.8.8.8", Some(Global)),
            ("10.0.0.1", Some(Private)),
            ("172.16.0.1", Some(Private)),
            ("192.168.1.1", Some(Private)),
            ("100.64.0.1", Some(Private)),
            ("169.254.0.1", Some(LinkLocal)),
            ("127.0.0.1", Some(Loopback)),
            ("0.0.0.0", None),
            ("192.0.2.1", None),
            ("198.18.0.1", None),
            ("224.0.0.1", None),
            ("255.255.255.255", None),
            ("2606:4700::1", Some(Global)),
            ("fd00::1", Some(Private)),
            ("fe80::1", Some(LinkLocal)),
            ("::1", Some(Loopback)),
            ("::", None),
            ("ff02::1", None),
            ("2001:db8::1", None),
            ("3fff::1", None),
        ] {
            assert_eq!(AddressScope::of(ip.parse().unwrap()), scope, "{ip}");
        }
    }

    #[test]
    fn prefers_wider_scope_then_ipv6_then_order() {
        let ips = ["fe80::1", "192.168.0.2", "8.8.8.8", "fd00::1", "fd00::2"];
        assert_eq!(choose("", &ips).unwrap(), "8.8.8.8:80");
        assert_eq!(choose("?scope=private", &ips).unwrap(), "[fd00::1]:80");
        assert_eq!(
            choose("?scope=private&version=V4", &ips).unwrap(),
            "192.168.0.2:80"
        );
        assert_eq!(choose("?scope=link-local", &ips).unwrap(), "[fe80::1%7]:80");
    }

    #[test]
    fn prefers_loopback_to_link_local() {
        let ips = ["fe80::1", "127.0.0.1", "::1"];
        assert_eq!(choose("", &ips).unwrap(), "[::1]:80");
    }

    #[test]
    fn nothing_matches() {
        assert_eq!(choose("?global", &["192.168.0.2"]), None);
        assert_eq!(choose("?version=V6", &["192.168.0.2"]), None);
        assert_eq!(choose("", &[]), None);
    }
}
