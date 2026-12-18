//! The structure of an encoded value: how many units it holds.

/// Counts the units of the encoded JSON `bytes`. A unit is one `{`, `[` or `,` outside a string.
///
/// Each value and each key of a document follows one unit, so a document has at most one node more than it has
/// units. The count is therefore a bound of the RAM of the parsed value. It takes one pass over the bytes and does
/// not parse them.
///
/// The rule is part of the protocol: a pointer carries the count, and every member counts the same way. Do not
/// change it without a bump of the wire version.
///
/// # Examples
///
/// ```
/// use habilis_network_doc::structure_units;
///
/// assert_eq!(structure_units(br#"{"a":[1,2],"b":{"c":3}}"#), 5);
/// ```
#[must_use]
pub fn structure_units(bytes: &[u8]) -> usize {
    let mut units = 0;
    let mut in_string = false;
    let mut escaped = false;
    for &byte in bytes {
        if in_string {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_string = false;
            }
        } else {
            match byte {
                b'"' => in_string = true,
                b'{' | b'[' | b',' => units += 1,
                _ => {}
            }
        }
    }
    units
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    #[test]
    fn braces_brackets_and_commas_are_units() {
        assert_eq!(
            super::structure_units(br#"{"a":[1,2],"b":{"c":3}}"#),
            5,
            "the units are the object, the array, 2 commas and the inner object"
        );
    }

    #[test]
    fn an_array_of_small_objects_has_two_units_for_each_object_but_the_first() {
        assert_eq!(
            super::structure_units(br#"{"a":[{"n":1},{"n":1}]}"#),
            5,
            "the second object adds its brace and the comma before it"
        );
    }

    #[test]
    fn a_long_string_adds_no_unit() {
        let text = format!(r#"{{"a":"{}"}}"#, "x".repeat(100_000));
        assert_eq!(
            super::structure_units(text.as_bytes()),
            1,
            "a string costs its RAM in bytes, so it adds no unit to the one of the object"
        );
    }

    #[test]
    fn the_characters_of_a_string_are_no_units() {
        assert_eq!(
            super::structure_units(br#"{"a":"{[,"}"#),
            1,
            "a brace, a bracket and a comma inside a string are text"
        );
    }

    #[test]
    fn an_escaped_quote_does_not_end_a_string() {
        assert_eq!(
            super::structure_units(br#"{"a":"x\", {[,"}"#),
            1,
            "the string goes on after an escaped quote, so what follows it is text"
        );
    }

    #[test]
    fn an_escaped_backslash_before_a_quote_does_end_the_string() {
        assert_eq!(
            super::structure_units(br#"{"a":"x\\","b":1}"#),
            2,
            "the string ends at its quote after an escaped backslash, so the comma that follows is a unit"
        );
    }

    #[test]
    fn empty_input_has_no_unit() {
        assert_eq!(super::structure_units(b""), 0, "no byte can hold a unit");
    }
}

/// The unit counter as a fuzz target: the cap that bounds the memory of a value, for any bytes.
#[cfg(test)]
mod fuzz {
    use serde_json::Value;

    use super as structure;

    /// The units of a parsed value, by a walk of the tree and not a scan of the text: a container is one unit, and each entry after the first is one
    /// more (the comma that separates it).
    fn walked(value: &Value) -> usize {
        match value {
            Value::Array(items) => {
                let mut units = 1 + items.len().saturating_sub(1);
                for item in items {
                    units += walked(item);
                }
                units
            }
            Value::Object(entries) => {
                let mut units = 1 + entries.len().saturating_sub(1);
                for entry in entries.values() {
                    units += walked(entry);
                }
                units
            }
            Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => 0,
        }
    }

    /// The property of the unit counter, for any bytes.
    ///
    /// - It never counts more units than bytes, and it counts the same twice.
    /// - It is the scan of a text that a parser accepts: for any bytes that `serde_json` reads as a value, the units are those of a walk of that
    ///   value. This is the differential that the proofs could not make, since a harness reached strings of a few bytes only: a backslash, an
    ///   escaped quote and a quote in a key all have to leave the scan where the parser leaves it.
    fn check_structure_units(bytes: &[u8]) {
        let units = structure::structure_units(bytes);
        assert!(units <= bytes.len(), "a unit takes a byte");
        assert_eq!(
            units,
            structure::structure_units(bytes),
            "the count is the same twice"
        );
        let parsed: serde_json::Result<Value> = serde_json::from_slice(bytes);
        if let Ok(value) = parsed {
            assert_eq!(
                units,
                walked(&value),
                "the scan of a text that parses is the walk of its value"
            );
        }
    }

    /// Any bytes, under the engine. Under `cargo test` this replays the checked-in corpus and crashes and runs no random input.
    #[test]
    fn units_hold_for_any_bytes() {
        bolero::check!()
            .with_iterations(0)
            .for_each(|bytes: &[u8]| check_structure_units(bytes));
    }

    /// Texts that a parser accepts and that carry what the scan is likeliest to get wrong, as the first inputs of the target.
    #[test]
    fn units_hold_for_texts_that_stress_the_scan() {
        let _guard = ::habilis_network_test_tracing::init();
        for text in [
            r#"{"a":[1,2],"b":{"c":3}}"#,
            r#"{"a":"x", {[,"}"#,
            r#"{"a":"x\","b":1}"#,
            r#"["\",",",""",[],{}]"#,
            r#"{ "k" : [ 1 , 2 , 3 ] , "e" : { } }"#,
            "[]",
            "{}",
            "null",
            r#""a,b,[c""#,
        ] {
            check_structure_units(text.as_bytes());
        }
    }
}
