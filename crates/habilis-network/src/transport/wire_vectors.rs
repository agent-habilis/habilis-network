//! The wire vectors of the engine planes that live under `transport`: the fixtures are in `wire-vectors/` of the crate.

use std::str;

use crate::beacon::BEACON_WHO_ALPN;
use crate::transport::unicast_acceptor::{DROPPED, HELD, NOT_TAKEN, UNCOMMITTED};
use crate::transport::webrtc::NUDGE_ALPN;
use crate::transport::{CHUNKS_ALPN, MESH_WEBRTC_SIGNAL_ALPN, UNICAST_ALPN, frame_length};

/// The table of the ALPN names: the bytes that a dial and a router agree on to tell the protocols of the engine apart, one line
/// per protocol, the short name and the name, tab between. A change of one of them splits the mesh in two that cannot talk,
/// so a change is typed here and in the fixture.
#[test]
fn the_alpn_table_is_the_fixture() {
    let alpns: [(&str, &[u8]); 5] = [
        ("unicast", UNICAST_ALPN),
        ("chunks", CHUNKS_ALPN),
        ("beacon-who", BEACON_WHO_ALPN),
        ("webrtc-signal", MESH_WEBRTC_SIGNAL_ALPN),
        ("nudge", NUDGE_ALPN),
    ];
    let lines: Vec<String> = alpns
        .iter()
        .map(|(name, alpn)| {
            let text = str::from_utf8(alpn).expect("an ALPN of the engine is text");
            format!("{name}\t{text}\n")
        })
        .collect();
    let table = lines.concat();

    assert_eq!(
        table,
        include_str!("../../wire-vectors/alpn-table.txt"),
        "the ALPN table differs from wire-vectors/alpn-table.txt"
    );
}

/// The bytes of a hex fixture: one line of lowercase hex.
fn bytes_of(fixture: &str) -> Vec<u8> {
    let hex = fixture.trim_end();
    assert_eq!(
        hex,
        hex.to_lowercase(),
        "a fixture of bytes is lowercase hex"
    );
    assert_eq!(hex.len() % 2, 0, "a fixture of bytes has whole bytes");
    let starts = (0..hex.len()).step_by(2);
    let pairs: Vec<&str> = starts.map(|at| &hex[at..at + 2]).collect();
    pairs
        .iter()
        .map(|pair| u8::from_str_radix(pair, 16).expect("a fixture of bytes is hex"))
        .collect()
}

/// A unicast frame opens with its length: four bytes, big endian. The value is above 2^24, so each byte tells its place.
#[test]
fn the_unicast_length_is_four_bytes_big_endian() {
    let length = 0x0102_0304_usize;
    let fixture = bytes_of(include_str!("../../wire-vectors/unicast-length.hex"));

    let encoded = frame_length::encode(length).expect("the length fits four bytes");

    assert_eq!(
        encoded.as_slice(),
        fixture.as_slice(),
        "the length differs from wire-vectors/unicast-length.hex"
    );
    let prefix: [u8; 4] = fixture.try_into().expect("a length is 4 bytes");
    assert_eq!(
        frame_length::decode(prefix),
        length,
        "the fixture names another length"
    );
}

/// The bytes after the frame, from the receiver: the byte that says "held", and the codes of the resets of a stream.
#[test]
fn the_unicast_held_byte_and_reset_codes_are_the_fixture() {
    let table = format!(
        "held\t{HELD}\nnot-taken\t{NOT_TAKEN}\nuncommitted\t{UNCOMMITTED}\ndropped\t{DROPPED}\n"
    );

    assert_eq!(
        table,
        include_str!("../../wire-vectors/unicast-codes.txt"),
        "the unicast codes differ from wire-vectors/unicast-codes.txt"
    );
}
