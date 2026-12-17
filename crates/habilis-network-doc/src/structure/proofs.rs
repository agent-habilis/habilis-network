//! Kani proofs of the structure units of an encoded value.

use crate::structure;

/// A document has no more units than bytes, so the count bounds the parse of the value by its size.
#[kani::proof]
#[kani::unwind(7)]
fn the_units_are_at_most_the_bytes() {
    let bytes: [u8; 5] = kani::any();
    let length: usize = kani::any_where(|length: &usize| *length <= bytes.len());

    let units = structure::structure_units(&bytes[..length]);

    assert!(units <= length, "a unit takes a byte");
    kani::cover!(
        units == length && length > 0,
        "a text of only units is reachable"
    );
    kani::cover!(units == 0, "a text with no unit is reachable");
}

/// Outside a string a brace, a bracket and a comma are the units and nothing else is: a text with no
/// quote counts them.
#[kani::proof]
#[kani::unwind(7)]
fn outside_a_string_the_units_are_the_braces_brackets_and_commas() {
    let bytes: [u8; 5] = kani::any();
    kani::assume(bytes.iter().all(|byte| *byte != b'"'));

    let units = structure::structure_units(&bytes);

    let expected = bytes
        .iter()
        .filter(|byte| matches!(**byte, b'{' | b'[' | b','))
        .count();
    assert_eq!(
        units, expected,
        "the units are the braces, brackets and commas"
    );
    kani::cover!(expected > 0, "a text with units is reachable");
}

/// Inside a string nothing counts, an escaped quote included: the bytes between a quote and its
/// closing quote add no unit, whatever they are, and an escaped quote does not close the string.
#[kani::proof]
#[kani::unwind(8)]
fn a_string_adds_no_unit_and_an_escaped_quote_does_not_close_it() {
    let inside: [u8; 3] = kani::any();
    kani::assume(inside.iter().all(|byte| *byte != b'"' && *byte != b'\\'));

    let plain = [b'"', inside[0], inside[1], inside[2], b'"'];
    let escaped = [b'"', inside[0], b'\\', b'"', inside[1], b'"', b','];

    assert_eq!(
        structure::structure_units(&plain),
        0,
        "the bytes of a string are no units"
    );
    assert_eq!(
        structure::structure_units(&escaped),
        1,
        "the escaped quote kept the string open, so the comma after it is the one unit"
    );
    kani::cover!(inside[0] == b',', "a comma inside a string is reachable");
}
