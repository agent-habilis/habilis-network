//! The wire vectors of the engine planes that live under `transport`: the fixtures are in `wire-vectors/` of the crate.

use std::str;

use crate::beacon::BEACON_WHO_ALPN;
use crate::transport::webrtc::NUDGE_ALPN;
use crate::transport::{CHUNKS_ALPN, MESH_WEBRTC_SIGNAL_ALPN, UNICAST_ALPN};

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
