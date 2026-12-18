//! Kani proofs of the STUN response parser: it reads datagrams from the network.

use std::array;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use crate::native::stun::{self, HEADER_LEN, MAGIC_COOKIE, Rejected, TRANSACTION_ID_LEN};

/// A Binding Success header for `transaction_id` that announces `body_len` bytes of body.
fn success_header(transaction_id: [u8; TRANSACTION_ID_LEN], body_len: u16) -> [u8; HEADER_LEN] {
    let mut header = [0u8; HEADER_LEN];
    header[0..2].copy_from_slice(&0x0101u16.to_be_bytes());
    header[2..4].copy_from_slice(&body_len.to_be_bytes());
    header[4..8].copy_from_slice(&MAGIC_COOKIE.to_be_bytes());
    header[8..].copy_from_slice(&transaction_id);
    header
}

/// An IPv4 address attribute of type `kind`: `reserved family port address`, masked when `xored`.
fn ipv4_attribute(kind: u16, port: u16, octets: [u8; 4], xored: bool) -> [u8; 12] {
    let (port_bits, address_bits) = if xored {
        let mask = MAGIC_COOKIE.to_be_bytes();
        (
            port ^ u16::try_from(MAGIC_COOKIE >> 16).unwrap_or(0),
            array::from_fn(|index| octets[index] ^ mask[index]),
        )
    } else {
        (port, octets)
    };
    let mut attribute = [0u8; 12];
    attribute[0..2].copy_from_slice(&kind.to_be_bytes());
    attribute[2..4].copy_from_slice(&8u16.to_be_bytes());
    attribute[5] = 0x01;
    attribute[6..8].copy_from_slice(&port_bits.to_be_bytes());
    attribute[8..12].copy_from_slice(&address_bits);
    attribute
}

/// An address attribute value of any length up to 20 and any bytes, masked or not, decodes to an address
/// or a reason and nothing panics: IPv4 needs 8 bytes of value, IPv6 needs 20, and a family that is
/// neither is refused with that family.
#[kani::proof]
#[kani::unwind(24)]
fn an_address_value_of_any_bytes_decodes_or_is_rejected_without_a_panic() {
    let transaction_id = [7u8; TRANSACTION_ID_LEN];
    let bytes: [u8; 20] = array::from_fn(|_| kani::any());
    let given: usize = kani::any_where(|given: &usize| *given <= 20);
    let xored: bool = kani::any();

    let decoded = stun::decode_address(&bytes[..given], &transaction_id, xored);

    match bytes[1] {
        0x01 if given >= 8 => assert!(decoded.is_ok(), "an IPv4 value of 8 bytes decodes"),
        0x02 if given >= 20 => assert!(decoded.is_ok(), "an IPv6 value of 20 bytes decodes"),
        0x01 | 0x02 => {}
        other if given >= 4 => assert_eq!(
            decoded,
            Err(Rejected::UnknownFamily(other)),
            "a family that is neither is refused"
        ),
        _ => {}
    }
    if given < 4 {
        assert_eq!(
            decoded,
            Err(Rejected::ShortAddress),
            "a value without a port is short"
        );
    }
    kani::cover!(
        decoded.is_ok_and(|address| address.is_ipv4()),
        "an IPv4 address"
    );
    kani::cover!(
        decoded.is_ok_and(|address| address.is_ipv6()),
        "an IPv6 address"
    );
    kani::cover!(
        matches!(decoded, Err(Rejected::UnknownFamily(_))),
        "an unknown family"
    );
}

/// An XOR-MAPPED-ADDRESS of an IPv4 address reads back as that address and port, for every address, port
/// and transaction id.
#[kani::proof]
#[kani::unwind(14)]
fn an_xor_mapped_ipv4_address_reads_back_as_itself() {
    let transaction_id: [u8; TRANSACTION_ID_LEN] = array::from_fn(|_| kani::any());
    let octets: [u8; 4] = array::from_fn(|_| kani::any());
    let port: u16 = kani::any();
    let mut message = [0u8; HEADER_LEN + 12];
    message[..HEADER_LEN].copy_from_slice(&success_header(transaction_id, 12));
    message[HEADER_LEN..].copy_from_slice(&ipv4_attribute(0x0020, port, octets, true));

    let parsed = stun::parse_binding_response(&message, &transaction_id);

    assert_eq!(
        parsed,
        Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::from(octets)), port)),
        "the masked address and port come back unmasked"
    );
    kani::cover!(port > 0 && octets[0] > 0, "an ordinary address");
}

/// When both a plain MAPPED-ADDRESS and an XOR-MAPPED-ADDRESS are there, the XORed one wins in either
/// order, and the plain one alone is still read.
#[kani::proof]
#[kani::unwind(14)]
fn the_xor_mapped_address_wins_over_the_plain_one_in_either_order() {
    let transaction_id: [u8; TRANSACTION_ID_LEN] = array::from_fn(|_| kani::any());
    let xor_octets: [u8; 4] = array::from_fn(|_| kani::any());
    let plain_octets: [u8; 4] = array::from_fn(|_| kani::any());
    let xor_port: u16 = kani::any();
    let plain_port: u16 = kani::any();
    let xor_first: bool = kani::any();
    let xor_attribute = ipv4_attribute(0x0020, xor_port, xor_octets, true);
    let plain_attribute = ipv4_attribute(0x0001, plain_port, plain_octets, false);
    let (first, second) = if xor_first {
        (xor_attribute, plain_attribute)
    } else {
        (plain_attribute, xor_attribute)
    };
    let mut message = [0u8; HEADER_LEN + 24];
    message[..HEADER_LEN].copy_from_slice(&success_header(transaction_id, 24));
    message[HEADER_LEN..HEADER_LEN + 12].copy_from_slice(&first);
    message[HEADER_LEN + 12..].copy_from_slice(&second);
    let mut alone = [0u8; HEADER_LEN + 12];
    alone[..HEADER_LEN].copy_from_slice(&success_header(transaction_id, 12));
    alone[HEADER_LEN..].copy_from_slice(&plain_attribute);

    let both = stun::parse_binding_response(&message, &transaction_id);
    let plain_only = stun::parse_binding_response(&alone, &transaction_id);

    assert_eq!(
        both,
        Ok(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::from(xor_octets)),
            xor_port
        )),
        "the XORed address wins whatever the order"
    );
    assert_eq!(
        plain_only,
        Ok(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::from(plain_octets)),
            plain_port
        )),
        "a plain address alone is read"
    );
    kani::cover!(xor_first, "the XORed attribute first");
    kani::cover!(!xor_first, "the plain attribute first");
}

/// The walk over any 12 bytes of body: each attribute it yields lies inside the body and starts after the
/// one before, a truncated attribute is the last item, and a body with no room for a header yields none.
#[kani::proof]
#[kani::unwind(16)]
fn the_attribute_walk_over_any_body_stays_inside_it_and_ends_at_a_truncated_attribute() {
    let body: [u8; 12] = array::from_fn(|_| kani::any());
    let given: usize = kani::any_where(|given: &usize| *given <= 12);
    let body = &body[..given];

    let mut walk = stun::attributes(body);
    let mut seen = 0usize;
    let mut position = 0usize;
    let mut ended_on_error = false;
    while let Some(item) = walk.next() {
        assert!(!ended_on_error, "nothing follows a truncated attribute");
        seen += 1;
        match item {
            Ok(attribute) => {
                // Read the header at the position that the padding rule gives: the walk finds the same type and the
                // same value there, so an attribute that starts anywhere else (a dropped padding) is caught.
                let length =
                    usize::from(u16::from_be_bytes([body[position + 2], body[position + 3]]));
                assert_eq!(
                    attribute.kind,
                    u16::from_be_bytes([body[position], body[position + 1]]),
                    "an attribute starts at the end of the one before, padded to four"
                );
                assert!(
                    attribute.value == &body[position + 4..position + 4 + length],
                    "its value is the bytes after its header"
                );
                position += 4 + length.next_multiple_of(4);
            }
            Err(reason) => {
                assert_eq!(
                    reason,
                    Rejected::TruncatedAttribute,
                    "the walk fails only by truncation"
                );
                ended_on_error = true;
            }
        }
        assert!(
            seen <= 3,
            "twelve bytes hold at most three attribute headers"
        );
    }

    kani::cover!(seen == 0 && given < 4, "a body with no room for a header");
    kani::cover!(ended_on_error, "a truncated attribute");
    kani::cover!(seen >= 2 && !ended_on_error, "two attributes");
}
