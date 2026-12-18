//! The wire vectors of the lookups: the fixtures are in `wire-vectors/` of the crate.

use crate::lookup::lan;
use iroh_gossip::proto::TopicId;

/// The tag that a member puts in the user data of its endpoint: `hn1:` and the first eight bytes of the SHA-256 of a label
/// and the topic, in lowercase hex. Another member compares it, so both ends must derive it alike.
#[test]
fn the_lan_member_tag_is_the_fixture() {
    let topic = TopicId::from_bytes([9; 32]);

    assert_eq!(
        format!("{}\n", lan::lan_member_tag(&topic)),
        include_str!("../../wire-vectors/lan-member-tag.txt"),
        "the tag differs from wire-vectors/lan-member-tag.txt"
    );
}
