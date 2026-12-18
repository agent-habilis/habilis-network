//! Kani proofs of the escape of a key.

use crate::binds_codec::{self, Written};

/// Every character is written so that the line keeps its fields and the key comes back: a character that is written plain
/// is none of the backslash, the tab and the newline; a character that is written escaped is a backslash and a letter that is
/// no tab and no newline, and reading that escape gives the character back. A key is a run of characters that are each
/// read after a backslash or not, so the round trip of one character is the round trip of every key.
#[kani::proof]
fn a_character_is_written_without_a_tab_or_a_newline_and_read_back() {
    let character: char = kani::any();

    match binds_codec::write_char(character) {
        Written::Plain(plain) => {
            assert!(plain == character, "a plain character was changed");
            assert!(
                plain != '\\' && plain != '\t' && plain != '\n',
                "a character of the line was written plain"
            );
        }
        Written::Escaped(letter) => {
            assert!(
                letter != '\t' && letter != '\n',
                "an escape letter splits the line"
            );
            assert!(
                binds_codec::read_escape(Some(letter)) == character,
                "an escape does not read back to its character"
            );
        }
    }
    kani::cover!(character == '\\', "a backslash");
    kani::cover!(character == '\t', "a tab");
    kani::cover!(character == '\n', "a newline");
    kani::cover!(character == 'a', "a plain character");
}

/// A backslash that ends the key is a backslash, and an unknown escape is the character after it.
#[kani::proof]
fn a_lone_backslash_and_an_unknown_escape_pass_through() {
    let after: char = kani::any();
    kani::assume(after != 't' && after != 'n');

    assert!(
        binds_codec::read_escape(None) == '\\',
        "a backslash at the end of a key is not itself"
    );
    assert!(
        binds_codec::read_escape(Some(after)) == after,
        "an unknown escape is not the character after the backslash"
    );
    kani::cover!(after == '\\', "an escaped backslash");
}
