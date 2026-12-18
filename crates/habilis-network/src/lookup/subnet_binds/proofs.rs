//! Kani proofs of the subnet of an interface address.

use crate::lookup::prefix::Prefix;
use crate::lookup::subnet_binds;

/// The subnet of an address is the network part and the prefix, for every prefix: the host bits are
/// zero, and the network part is the address with its host bits cleared.
#[kani::proof]
fn the_subnet_of_an_address_is_its_network_part_at_its_prefix() {
    let address: u32 = kani::any();
    let bits: u8 = kani::any_where(|bits: &u8| *bits <= 32);
    let prefix = Prefix::try_new(bits).expect("at most 32 bits");

    let (network, kept) = subnet_binds::subnet_key(address, prefix);

    assert_eq!(kept, prefix, "the prefix stays");
    let host_bits = 32 - u32::from(bits);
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
    kani::cover!(bits == 0, "a prefix of zero is reachable");
    kani::cover!(bits == 32, "a host route is reachable");
}

/// A prefix past 32 bits is refused, and one of 32 or less is kept as it is.
#[kani::proof]
fn a_prefix_past_32_bits_is_refused_and_any_other_is_kept() {
    let bits: u8 = kani::any();

    let prefix = Prefix::try_new(bits);

    assert_eq!(
        prefix.is_some(),
        bits <= 32,
        "only 32 bits or less is a prefix"
    );
    if let Some(prefix) = prefix {
        assert_eq!(prefix.bits(), bits, "the bits stay");
    }
    kani::cover!(prefix.is_none(), "a refused prefix is reachable");
    kani::cover!(prefix.is_some(), "a kept prefix is reachable");
}

/// Two addresses are in one subnet exactly when they agree on the top `prefix` bits: the key is the
/// same for them and for no others, whatever the prefix.
#[kani::proof]
fn two_addresses_share_a_subnet_exactly_when_their_network_parts_agree() {
    let first: u32 = kani::any();
    let second: u32 = kani::any();
    let bits: u8 = kani::any_where(|bits: &u8| *bits <= 32);
    let prefix = Prefix::try_new(bits).expect("at most 32 bits");

    let same = subnet_binds::subnet_key(first, prefix) == subnet_binds::subnet_key(second, prefix);

    let host_bits = 32 - u32::from(bits);
    let agree = host_bits == 32 || first >> host_bits == second >> host_bits;
    assert_eq!(same, agree, "one subnet means the same top bits");
    kani::cover!(
        same && first != second,
        "two addresses in one subnet are reachable"
    );
    kani::cover!(!same, "two addresses in two subnets are reachable");
}
