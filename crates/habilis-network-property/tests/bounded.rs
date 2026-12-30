//! The bounded helpers: a size is in its range, and each size occurs.

use std::collections::BTreeSet;

use arbitrary::Unstructured;

use habilis_network_property::{Property, collection, text, unicode_char, unicode_text};

#[test]
fn a_collection_takes_each_length_of_its_range() {
    let _guard = ::habilis_network_test_tracing::init();
    let mut lengths = BTreeSet::new();
    Property::new(64).check(|input| {
        let items: Vec<u8> = collection(input, 0..=5, |input| input.int_in_range(0_u8..=9))?;
        lengths.insert(items.len());
        Ok(())
    });
    assert_eq!(lengths, BTreeSet::from([0, 1, 2, 3, 4, 5]), "lengths");
}

#[test]
fn a_length_of_0_gives_an_empty_value() {
    let _guard = ::habilis_network_test_tracing::init();
    Property::new(16).check(|input| {
        let items: Vec<u8> = collection(input, 0..=0, |input| input.int_in_range(0_u8..=9))?;
        assert_eq!(items, Vec::new(), "no item");
        assert_eq!(text(input, 0..=0, "ab")?, "", "no character");
        assert_eq!(unicode_text(input, 0..=0)?, "", "no character");
        let _: u8 = input.arbitrary()?;
        Ok(())
    });
}

#[test]
fn text_takes_only_the_characters_of_its_set() {
    let _guard = ::habilis_network_test_tracing::init();
    let mut seen = BTreeSet::new();
    Property::new(64).check(|input| {
        let value = text(input, 1..=8, "aé☃")?;
        assert!((1..=8).contains(&value.chars().count()), "{value}");
        seen.extend(value.chars());
        Ok(())
    });
    assert_eq!(seen, BTreeSet::from(['a', 'é', '☃']), "characters");
}

#[test]
fn unicode_text_holds_each_utf8_width() {
    let _guard = ::habilis_network_test_tracing::init();
    let mut widths = BTreeSet::new();
    Property::new(256).check(|input| {
        let value = unicode_text(input, 0..=20)?;
        widths.extend(value.chars().map(char::len_utf8));
        Ok(())
    });
    assert_eq!(widths, BTreeSet::from([1, 2, 3, 4]), "widths");
}

#[test]
fn a_unicode_character_skips_no_case() {
    let _guard = ::habilis_network_test_tracing::init();
    let mut above_the_surrogates = false;
    let tally = Property::new(512).check(|input| {
        for _ in 0..64 {
            let character = unicode_char(input)?;
            above_the_surrogates |= ('\u{E000}'..='\u{FFFF}').contains(&character);
        }
        Ok(())
    });
    assert_eq!(tally.skipped(), 0, "each number is a character");
    assert!(above_the_surrogates, "no character from 0xE000 to 0xFFFF");
}

/// The bytes choose width 3 and then the number: 0xD7FF stays, and 0xD800 jumps the surrogates.
#[test]
fn the_numbers_jump_the_surrogates() {
    let _guard = ::habilis_network_test_tracing::init();
    for (bytes, expected) in [
        ([2, 0xcf, 0xff], '\u{D7FF}'),
        ([2, 0xd0, 0x00], '\u{E000}'),
        // The first number past the range of width 3 starts the range again.
        ([2, 0xf0, 0x00], '\u{800}'),
    ] {
        let character = unicode_char(&mut Unstructured::new(&bytes));
        assert_eq!(character, Ok(expected), "{bytes:?}");
    }
}
