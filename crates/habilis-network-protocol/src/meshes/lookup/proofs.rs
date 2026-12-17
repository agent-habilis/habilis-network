//! Kani proofs of the lookup flags of a mesh id.

use crate::meshes::lookup::{self, RelayBits};

/// A flags byte that parses is the one byte that its lookups encode to, so one config has one id.
/// Every byte with a bit that no lookup owns is refused, and so is the custom ladder bit without the
/// relay bit.
#[kani::proof]
fn a_flags_byte_that_parses_is_the_byte_its_lookups_encode_to() {
    let flags: u8 = kani::any();

    let parsed = lookup::parse_flags(flags);

    if flags & 0b1111_0000 != 0 {
        assert!(parsed.is_err(), "a bit that no lookup owns is refused");
    }
    if flags & 0b1100 == 0b1000 {
        assert!(parsed.is_err(), "the custom bit needs the relay bit");
    }
    if let Ok((mdns, dht, relay)) = parsed {
        assert_eq!(
            lookup::flags_byte(mdns, dht, relay),
            flags,
            "the lookups encode to the byte they came from"
        );
        kani::cover!(mdns && dht, "both lookups on is reachable");
        kani::cover!(relay == RelayBits::Pinned, "the pinned relay is reachable");
        kani::cover!(relay == RelayBits::Custom, "a custom ladder is reachable");
    }
    kani::cover!(parsed.is_err(), "a refused byte is reachable");
}

/// The lookups encode to a byte that parses back to them, for every choice of the two lookups and
/// the relay.
#[kani::proof]
fn the_lookups_parse_back_from_the_byte_they_encode_to() {
    let mdns: bool = kani::any();
    let dht: bool = kani::any();
    let relay = match kani::any_where(|choice: &u8| *choice < 3) {
        0 => RelayBits::Off,
        1 => RelayBits::Pinned,
        _ => RelayBits::Custom,
    };

    let parsed = lookup::parse_flags(lookup::flags_byte(mdns, dht, relay));

    assert_eq!(
        parsed,
        Ok((mdns, dht, relay)),
        "the byte parses back to the lookups"
    );
    kani::cover!(
        mdns && !dht && relay == RelayBits::Custom,
        "a custom ladder with mdns is reachable"
    );
}
