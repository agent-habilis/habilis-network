//! The wire constants of the membership app, pinned by fixture files in `wire-vectors/`.

use crate::membership::MSG_TAG;
use crate::row::{Row, check_text_rows};

/// The tag of the one `App` frame that a member sends: the text that a consumer reads is a frame with this tag, so a
/// change of it splits the mesh into members that do not read each other's messages.
fn app_tags() -> String {
    format!("msg\t{MSG_TAG}")
}

const TABLES: &[Row<String>] = &[Row {
    file: "membership-app-tags.txt",
    text: include_str!("../../wire-vectors/membership-app-tags.txt"),
    value: app_tags,
}];

#[test]
fn the_app_tags_are_written_as_their_fixture() {
    check_text_rows(TABLES);
}
