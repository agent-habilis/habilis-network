//! The bounded helpers: a size is in its range, and each size occurs.

use std::collections::BTreeSet;

use habilis_network_property::{Property, collection, text, unicode_text};

#[test]
fn a_collection_takes_each_length_of_its_range() {
    let _guard = ::habilis_network_test_tracing::init();
    let mut lengths = BTreeSet::new();
    Property::new(64).check(|input| {
        let items = collection(input, 0..=5, |input| input.int_in_range(0_u8..=9))?;
        lengths.insert(items.len());
        Ok(())
    });
    assert_eq!(lengths, BTreeSet::from([0, 1, 2, 3, 4, 5]));
}

#[test]
fn a_length_of_0_gives_an_empty_value() {
    let _guard = ::habilis_network_test_tracing::init();
    Property::new(16).check(|input| {
        assert!(collection(input, 0..=0, |input| input.int_in_range(0_u8..=9))?.is_empty());
        assert!(text(input, 0..=0, "ab")?.is_empty());
        assert!(unicode_text(input, 0..=0)?.is_empty());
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
    assert_eq!(seen, BTreeSet::from(['a', 'é', '☃']));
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
    assert_eq!(widths, BTreeSet::from([1, 2, 3, 4]));
}
