//! The wire vectors of the lookups: the fixtures are in `wire-vectors/` of the crate.

use iroh_gossip::proto::TopicId;

use crate::lookup::lan;
use crate::row::{Row, check_text_rows};

/// The tag that a member puts in the user data of its endpoint: `hn1:` and the first eight bytes of the SHA-256 of a label
/// and the topic, in lowercase hex. Another member compares it, so both ends must derive it alike.
fn member_tag() -> String {
    lan::lan_member_tag(&TopicId::from_bytes([9; 32]))
}

/// The tags.
const TABLES: &[Row<String>] = &[Row {
    file: "lan-member-tag.txt",
    text: include_str!("../../wire-vectors/lan-member-tag.txt"),
    value: member_tag,
}];

#[test]
fn the_tags_are_written_as_their_fixtures() {
    check_text_rows(TABLES);
}
