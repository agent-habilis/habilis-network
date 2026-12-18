//! Kani proofs of the escaped length of a scalar of a message, for every `char`.

use crate::membership::membership_app;

/// For every scalar, the escaped length is at least its UTF-8 length (a message is never counted shorter than its bytes), at
/// most six, and a control character below the space is never counted as one byte: it takes at least the two bytes of
/// an escape. That the lengths are exactly what `serde_json` writes is the unit test over every scalar.
#[kani::proof]
fn a_scalar_is_never_counted_shorter_than_its_bytes_and_a_control_is_escaped() {
    let scalar: char = kani::any();

    let length = membership_app::escaped_scalar_len(scalar);

    assert!(
        length >= scalar.len_utf8(),
        "a scalar is never counted shorter than its UTF-8 bytes"
    );
    assert!(
        length <= 6,
        "no scalar takes more than the six bytes of a unicode escape"
    );
    if scalar < ' ' {
        assert!(
            length >= 2,
            "a control character is written as an escape, not as one byte"
        );
    }
    // What `serde_json` writes: a quote and a backslash take two bytes, as the five short controls do, any other control takes
    // the six of a unicode escape, and every other scalar goes as its own bytes.
    if matches!(scalar, '"' | '\\' | '\u{8}' | '\u{c}' | '\n' | '\t' | '\r') {
        assert_eq!(
            length, 2,
            "a quote, a backslash and a short control take two bytes"
        );
    } else if scalar < ' ' {
        assert_eq!(
            length, 6,
            "another control takes the six bytes of a unicode escape"
        );
    } else {
        assert_eq!(
            length,
            scalar.len_utf8(),
            "any other scalar is written as it is"
        );
    }
    kani::cover!(
        scalar < ' ' && length == 6,
        "a control character written as a unicode escape"
    );
    kani::cover!(scalar == '"', "a quote");
    kani::cover!(scalar > '\u{7f}', "a scalar of more than one byte");
}
