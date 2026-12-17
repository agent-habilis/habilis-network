//! Kani proofs of the subnet of an interface address.

use crate::lookup::subnet_binds;

/// The subnet of an address is the network part and the prefix, for every prefix that the OS can give
/// as a `u8`: the prefix is at most 32, the host bits are zero, the network part is the address with its
/// host bits cleared, and a prefix past 32 is the host route.
#[kani::proof]
fn the_subnet_of_an_address_is_its_network_part_at_a_prefix_of_at_most_32_bits() {
    let address: u32 = kani::any();
    let prefix_len: u8 = kani::any();

    let (network, prefix) = subnet_binds::subnet_key(address, prefix_len);

    assert!(
        prefix <= 32,
        "the prefix of an IPv4 address is at most 32 bits"
    );
    if prefix_len > 32 {
        assert_eq!(
            (network, prefix),
            (address, 32),
            "a prefix past 32 is the host route"
        );
    } else {
        assert_eq!(prefix, prefix_len, "a prefix of 32 or less stays");
        let host_bits = 32 - u32::from(prefix);
        if host_bits == 32 {
            assert_eq!(network, 0, "a prefix of zero has no network part");
        } else {
            assert_eq!(
                network >> host_bits,
                address >> host_bits,
                "the network part is the top bits"
            );
            assert_eq!(
                network & ((1 << host_bits) - 1),
                0,
                "the host bits are zero"
            );
        }
    }
    kani::cover!(prefix_len == 0, "a prefix of zero is reachable");
    kani::cover!(prefix_len == 32, "a host route is reachable");
    kani::cover!(prefix_len > 32, "a prefix past 32 is reachable");
}

/// Two addresses are in one subnet exactly when they agree on the top `prefix` bits: the key is the
/// same for them and for no others, whatever the prefix.
#[kani::proof]
fn two_addresses_share_a_subnet_exactly_when_their_network_parts_agree() {
    let first: u32 = kani::any();
    let second: u32 = kani::any();
    let prefix_len: u8 = kani::any_where(|prefix: &u8| *prefix <= 32);

    let same =
        subnet_binds::subnet_key(first, prefix_len) == subnet_binds::subnet_key(second, prefix_len);

    let host_bits = 32 - u32::from(prefix_len);
    let agree = host_bits == 32 || first >> host_bits == second >> host_bits;
    assert_eq!(same, agree, "one subnet means the same top bits");
    kani::cover!(
        same && first != second,
        "two addresses in one subnet are reachable"
    );
    kani::cover!(!same, "two addresses in two subnets are reachable");
}
