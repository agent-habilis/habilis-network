//! Kani proof of the alphabet of a hash in a file stem.

use crate::file_stem::{BASE32, base32};

/// Every 40 bits give 8 characters of the alphabet.
#[kani::proof]
#[kani::unwind(10)]
fn a_group_gives_8_characters_of_the_alphabet() {
    let group: [u8; 5] = [
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
        kani::any(),
    ];
    let text = base32(group);
    assert!(text.len() == 8, "40 bits are 8 characters of 5 bits");
    let mut place = 0;
    while place < 8 {
        let byte = text.as_bytes()[place];
        assert!(
            byte.is_ascii_lowercase() || (b'2'..=b'7').contains(&byte),
            "a character of the alphabet, which has no uppercase letter"
        );
        place += 1;
    }
    kani::cover!(text.as_bytes()[0] == BASE32[31], "the last character");
}
