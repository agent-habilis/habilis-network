//! Where the far end of a direct path is.

use std::fmt;
use std::net::{IpAddr, Ipv6Addr};

use serde::Serialize;

use super::OwnNet;

#[cfg(kani)]
mod proofs;

/// Where the far end of a path is, seen from this computer.
///
/// ```
/// use habilis_network::topology::PathPlace;
///
/// assert_eq!(PathPlace::Network.to_string(), "network");
/// assert_eq!(serde_json::to_string(&PathPlace::Local).unwrap(), "\"local\"");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum PathPlace {
    /// This computer.
    Local,
    /// A network that this computer is directly connected to. An interface that holds a single
    /// address, as some VPN interfaces do (a /32), has no network beside itself: what goes to
    /// another address through it is [`Self::Internet`].
    Network,
    /// Anywhere else. The relay is always here.
    Internet,
}

impl PathPlace {
    /// The lowercase name of this place, matching its JSON representation.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Network => "network",
            Self::Internet => "internet",
        }
    }

    /// The place of the address `remote`, on a computer whose interfaces hold `own`. A loopback
    /// address or an own one is local. A link-local address, and one in the subnet of an own
    /// address, is on a network of this computer. An `IPv4` address in `IPv6` form reads as `IPv4`.
    pub(crate) fn of(remote: IpAddr, own: &[OwnNet]) -> Self {
        let remote = remote.to_canonical();
        if remote.is_loopback() || own.iter().any(|net| net.is_address(remote)) {
            return Self::Local;
        }
        if is_link_local(remote) || own.iter().any(|net| net.holds(remote)) {
            return Self::Network;
        }
        Self::Internet
    }
}

fn is_link_local(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(v4) => v4.is_link_local(),
        IpAddr::V6(v6) => Ipv6Addr::is_unicast_link_local(&v6),
    }
}

impl fmt::Display for PathPlace {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use std::net::IpAddr;

    use super::PathPlace;
    use crate::topology::OwnNet;

    fn address(text: &str) -> IpAddr {
        text.parse().expect("an address")
    }

    fn own() -> Vec<OwnNet> {
        [
            ("192.168.1.20", 24),
            ("10.8.0.2", 16),
            ("100.64.0.7", 32),
            ("2001:db8:1:2::20", 64),
        ]
        .into_iter()
        .map(|(text, prefix)| OwnNet::new(address(text), prefix))
        .collect()
    }

    fn place(remote: &str) -> PathPlace {
        PathPlace::of(address(remote), &own())
    }

    #[test]
    fn a_loopback_or_own_address_is_local() {
        for remote in [
            "127.0.0.1",
            "127.8.9.1",
            "::1",
            "192.168.1.20",
            "2001:db8:1:2::20",
        ] {
            assert_eq!(place(remote), PathPlace::Local, "{remote}");
        }
    }

    #[test]
    fn a_link_local_address_is_on_the_network() {
        for remote in ["169.254.7.7", "fe80::1"] {
            assert_eq!(place(remote), PathPlace::Network, "{remote}");
        }
    }

    #[test]
    fn an_address_in_the_subnet_of_an_own_one_is_on_the_network() {
        for remote in ["192.168.1.99", "10.8.255.1", "2001:db8:1:2:ffff::1"] {
            assert_eq!(place(remote), PathPlace::Network, "{remote}");
        }
    }

    /// The real prefix counts, not the private ranges, and a /32 holds its own address only.
    #[test]
    fn an_address_outside_every_subnet_is_on_the_internet() {
        for remote in [
            "192.168.2.1",
            "10.9.0.1",
            "172.16.0.1",
            "100.64.0.8",
            "8.8.8.8",
            "2001:db8:1:3::1",
            "fd00::1",
        ] {
            assert_eq!(place(remote), PathPlace::Internet, "{remote}");
        }
    }

    #[test]
    fn an_ipv4_address_in_ipv6_form_reads_as_ipv4() {
        assert_eq!(place("::ffff:127.0.0.1"), PathPlace::Local, "loopback");
        assert_eq!(place("::ffff:192.168.1.20"), PathPlace::Local, "own");
        assert_eq!(place("::ffff:192.168.1.99"), PathPlace::Network, "subnet");
        assert_eq!(place("::ffff:8.8.8.8"), PathPlace::Internet, "far");
    }

    /// An interface with a prefix of length 0 names no subnet, or every address would be on it.
    #[test]
    fn a_prefix_of_length_zero_holds_no_address() {
        let own = [OwnNet::new(address("10.0.0.1"), 0)];

        assert_eq!(
            PathPlace::of(address("8.8.8.8"), &own),
            PathPlace::Internet,
            "no subnet"
        );
    }
}
