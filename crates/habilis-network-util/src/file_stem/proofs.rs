//! Kani proof of the alphabet of a hash in a file stem.

use crate::file_stem::{BASE32, base32_bytes};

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
    let characters = base32_bytes(group);
    let mut place = 0;
    while place < characters.len() {
        let byte = characters[place];
        assert!(
            byte.is_ascii_lowercase() || (b'2'..=b'7').contains(&byte),
            "a character of the alphabet, which has no uppercase letter"
        );
        place += 1;
    }
    kani::cover!(characters[0] == BASE32[31], "the last character");
}
