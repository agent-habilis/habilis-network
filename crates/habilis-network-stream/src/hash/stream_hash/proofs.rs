//! Kani proofs of the flags byte of a stream hash.

use crate::hash::stream_hash::{self, StreamFlags};

/// A flags byte that parses is the one byte that its transports encode to, so one hash has one
/// spelling. Every byte with an unknown bit is refused, and so is a byte that leaves out both `udp`
/// and `webrtc`: a hash that names no direct path never decodes.
#[kani::proof]
fn a_flags_byte_that_parses_names_a_direct_path_and_encodes_to_itself() {
    let flags: u8 = kani::any();

    let parsed = stream_hash::parse_flags(flags);

    if flags & !0b0111 != 0 {
        assert!(parsed.is_err(), "a bit that no flag owns is refused");
    }
    if flags & 0b0110 == 0b0110 {
        assert!(parsed.is_err(), "no udp and no webrtc names no direct path");
    }
    if let Ok(transports) = parsed {
        assert!(
            transports.udp || transports.webrtc,
            "an accepted byte names a direct path"
        );
        assert_eq!(
            stream_hash::flags_byte(transports),
            flags,
            "the transports encode to the byte they came from"
        );
        kani::cover!(transports.relay_transport, "the relay bit is reachable");
        kani::cover!(!transports.udp, "a webrtc only hash is reachable");
    }
    kani::cover!(parsed.is_err(), "a refused byte is reachable");
}

/// Every transport list that has a direct path writes a byte that parses back to it.
#[kani::proof]
fn every_transport_list_with_a_direct_path_round_trips() {
    let udp: bool = kani::any();
    let webrtc: bool = kani::any();
    let relay_transport: bool = kani::any();
    kani::assume(udp || webrtc);
    let flags = StreamFlags {
        udp,
        webrtc,
        relay_transport,
    };

    let parsed = stream_hash::parse_flags(stream_hash::flags_byte(flags));

    assert_eq!(parsed.ok(), Some(flags), "the byte parses back to the list");
    kani::cover!(
        !udp && webrtc && relay_transport,
        "a webrtc only list with the relay is reachable"
    );
}
