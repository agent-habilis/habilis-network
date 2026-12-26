//! The wire vectors of the lookups: the fixtures are in `wire-vectors/` of the crate.

use iroh_gossip::proto::TopicId;

use crate::lookup::{LanService, mdns};
use crate::row::{Row, check_text_rows};

/// The mDNS service of a mesh: `hn1` and the first six bytes of the SHA-256 of a label and the topic, in lowercase hex.
/// Two members meet in it, so both ends must derive it alike.
fn service() -> String {
    let service = LanService::Mesh(TopicId::from_bytes([9; 32]));
    service.name().expect("a mesh has a service")
}

/// The mark that a member puts in the user data of its endpoint. Another member compares it.
fn member_mark() -> String {
    mdns::MEMBER_MARK.to_owned()
}

/// The name of the service and the mark.
const TABLES: &[Row<String>] = &[
    Row {
        file: "lan-service.txt",
        text: include_str!("../../wire-vectors/lan-service.txt"),
        value: service,
    },
    Row {
        file: "lan-member-mark.txt",
        text: include_str!("../../wire-vectors/lan-member-mark.txt"),
        value: member_mark,
    },
];

#[test]
fn the_names_are_written_as_their_fixtures() {
    check_text_rows(TABLES);
}
