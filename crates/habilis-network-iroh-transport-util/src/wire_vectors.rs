//! The wire constants of this crate, pinned by the files in `wire-vectors/` (AGENTS.md > Newtypes > Wire format).
//!
//! The transport ids tag a custom address, so two peers must agree on them. A row names a fixture, holds its text, and builds
//! the value from the constants. A row that fails prints the text it got, to paste into the fixture.

use crate::{MULTIHOP_TRANSPORT_ID, WEBRTC_TRANSPORT_ID};

/// One vector: the fixture file, its text, and the value that it is the wire form of.
struct Row<Value> {
    file: &'static str,
    text: &'static str,
    value: fn() -> Value,
}

/// The transport ids, one line each.
const IDS: &[Row<String>] = &[Row {
    file: "transport-ids.txt",
    text: include_str!("../wire-vectors/transport-ids.txt"),
    value: || {
        format!(
            "WEBRTC_TRANSPORT_ID\t{WEBRTC_TRANSPORT_ID:#x}\nMULTIHOP_TRANSPORT_ID\t{MULTIHOP_TRANSPORT_ID:#x}"
        )
    },
}];

#[test]
fn the_transport_ids_are_the_fixture() {
    let _guard = ::habilis_network_test_tracing::init();
    for Row { file, text, value } in IDS {
        let fixture = text
            .strip_suffix('\n')
            .expect("a fixture ends with one newline");

        assert_eq!(
            value(),
            fixture,
            "{file}: the text it is written as, to paste into the fixture"
        );
    }
}
