use std::net::{IpAddr, Ipv4Addr};

use super::PathPlace;
use crate::topology::OwnNet;

/// Every IPv4 remote and every own IPv4 address with every prefix length.
#[kani::proof]
fn a_place_is_as_near_as_the_address_says() {
    let remote_bits: u32 = kani::any();
    let own_bits: u32 = kani::any();
    let prefix_len: u8 = kani::any();
    kani::assume(prefix_len <= 32);
    let remote = Ipv4Addr::from_bits(remote_bits);
    let own = [OwnNet::new(
        IpAddr::V4(Ipv4Addr::from_bits(own_bits)),
        prefix_len,
    )];

    let place = PathPlace::of(IpAddr::V4(remote), &own);

    let is_local = remote.is_loopback() || remote_bits == own_bits;
    assert!(
        (place == PathPlace::Local) == is_local,
        "only a loopback or own address is this computer"
    );
    let in_subnet =
        prefix_len != 0 && (remote_bits ^ own_bits) >> (32 - u32::from(prefix_len)) == 0;
    let is_near = remote.is_link_local() || in_subnet;
    assert!(
        (place == PathPlace::Network) == (!is_local && is_near),
        "the network is the link and the subnet"
    );
    kani::cover!(place == PathPlace::Local, "a local address");
    kani::cover!(place == PathPlace::Network, "an address on the network");
    kani::cover!(place == PathPlace::Internet, "an address on the internet");
}
