//! The wire vectors of the engine planes that live under `transport`: the fixtures are in `wire-vectors/` of the crate.

use std::str;

use crate::beacon::BEACON_WHO_ALPN;
use crate::row::{Row, bytes_of, check_text_rows, hex_of};
use crate::transport::unicast_acceptor::{DROPPED, HELD, NOT_TAKEN, UNCOMMITTED};
use crate::transport::webrtc::NUDGE_ALPN;
use crate::transport::{CHUNKS_ALPN, MESH_WEBRTC_SIGNAL_ALPN, UNICAST_ALPN, frame_length};

/// The ALPN names: the bytes that a dial and a router agree on to tell the protocols of the engine apart, one line per
/// protocol, the short name and the name, tab between. A change of one of them splits the mesh in two that cannot talk.
fn alpn_table() -> String {
    let alpns: [(&str, &[u8]); 5] = [
        ("unicast", UNICAST_ALPN),
        ("chunks", CHUNKS_ALPN),
        ("beacon-who", BEACON_WHO_ALPN),
        ("webrtc-signal", MESH_WEBRTC_SIGNAL_ALPN),
        ("nudge", NUDGE_ALPN),
    ];
    let lines: Vec<String> = alpns
        .iter()
        .map(|(name, alpn)| format!("{name}\t{}", str::from_utf8(alpn).expect("an ALPN is text")))
        .collect();
    lines.join("\n")
}

/// The byte that says "held", and the codes of the resets of a unicast stream.
fn unicast_codes() -> String {
    format!("held\t{HELD}\nnot-taken\t{NOT_TAKEN}\nuncommitted\t{UNCOMMITTED}\ndropped\t{DROPPED}")
}

/// The tables of names and codes.
const TABLES: &[Row<String>] = &[
    Row {
        file: "alpn-table.txt",
        text: include_str!("../../wire-vectors/alpn-table.txt"),
        value: alpn_table,
    },
    Row {
        file: "unicast-codes.txt",
        text: include_str!("../../wire-vectors/unicast-codes.txt"),
        value: unicast_codes,
    },
];

/// The length that opens a unicast frame: four bytes, big endian. The value is above 2^24, so each byte tells its place.
const LENGTHS: &[Row<usize>] = &[Row {
    file: "unicast-length.hex",
    text: include_str!("../../wire-vectors/unicast-length.hex"),
    value: || 0x0102_0304,
}];

#[test]
fn the_tables_are_written_as_their_fixtures() {
    check_text_rows(TABLES);
}

#[test]
fn a_unicast_length_is_written_as_its_fixture_and_read_back_from_it() {
    for row in LENGTHS {
        let length = (row.value)();
        let written = frame_length::encode(length).expect("the length fits four bytes");

        assert_eq!(
            hex_of(&written),
            row.fixture(),
            "{}: the bytes it is written as, to paste into the fixture",
            row.file
        );
        let prefix: [u8; 4] = bytes_of(row.fixture())
            .try_into()
            .expect("a length is four bytes");
        assert_eq!(frame_length::decode(prefix), length, "{}: length", row.file);
    }
}
