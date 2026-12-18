//! Kani proofs of the identifier character rules.

use crate::identifier;

/// A nickname forbids every scalar that a mesh name forbids, and the two path separators besides, and
/// nothing else.
#[kani::proof]
fn a_nickname_forbids_exactly_the_mesh_name_set_and_the_path_separators() {
    let scalar: char = kani::any();

    let nickname = identifier::is_forbidden(scalar);
    let mesh_name = identifier::is_forbidden_mesh_name(scalar);

    assert_eq!(
        nickname,
        mesh_name || scalar == '/' || scalar == '\\',
        "the nickname rule is the mesh name rule plus the path separators"
    );
    kani::cover!(
        nickname && !mesh_name,
        "a path separator is only a nickname error"
    );
    kani::cover!(
        mesh_name,
        "a control or reserved scalar is forbidden in both"
    );
    kani::cover!(!nickname, "an ordinary scalar is allowed");
}

/// The display reserved scalars, the 12 bidi controls, every ASCII control and the space are
/// forbidden in both kinds of name; a plain ASCII letter or digit never is, and neither are the emoji
/// joiners ZWNJ and ZWJ, which the bidi set leaves out.
#[kani::proof]
fn the_unsafe_scalars_are_forbidden_and_letters_are_not() {
    let scalar: char = kani::any();

    if matches!(
        scalar,
        '<' | '>'
            | '#'
            | '\u{061C}'
            | '\u{200E}'
            | '\u{200F}'
            | '\u{202A}'
            | '\u{202B}'
            | '\u{202C}'
            | '\u{202D}'
            | '\u{202E}'
            | '\u{2066}'
            | '\u{2067}'
            | '\u{2068}'
            | '\u{2069}'
    ) || scalar.is_ascii_control()
        || scalar == ' '
    {
        assert!(
            identifier::is_forbidden_mesh_name(scalar),
            "an unsafe scalar is forbidden"
        );
    }
    if scalar.is_ascii_alphanumeric() {
        assert!(
            !identifier::is_forbidden(scalar),
            "a letter or a digit is allowed"
        );
    }
    assert!(
        !identifier::is_forbidden('\u{200C}') && !identifier::is_forbidden('\u{200D}'),
        "ZWNJ and ZWJ are allowed, emoji sequences need them"
    );
    kani::cover!(
        scalar == '\u{202E}',
        "the right to left override is reachable"
    );
    kani::cover!(scalar.is_ascii_alphanumeric(), "a letter is reachable");
}

/// The refusal of an identifier of up to 34 scalars, whose first and last are symbolic and whose
/// middle is plain: none for 1 to 32 clean scalars, a length refusal outside the bounds, and the
/// length wins over a forbidden scalar.
#[kani::proof]
#[kani::unwind(36)]
fn an_identifier_is_refused_by_length_before_charset() {
    let first: char = kani::any();
    let last: char = kani::any();
    let count: usize = kani::any_where(|count: &usize| *count <= 34);
    let chars = (0..count).map(|at| {
        if at == 0 {
            first
        } else if at + 1 == count {
            last
        } else {
            'a'
        }
    });

    let refused = identifier::refusal(chars, identifier::is_forbidden);

    let forbidden = count >= 1
        && (identifier::is_forbidden(first) || (count >= 2 && identifier::is_forbidden(last)));
    if count == 0 || count > 32 {
        assert!(
            matches!(refused, Some(identifier::Refusal::Length(length)) if length == count),
            "a count outside 1..=32 is a length refusal, whatever the scalars"
        );
    } else if forbidden {
        assert!(
            matches!(refused, Some(identifier::Refusal::Charset)),
            "a forbidden scalar inside the bounds is a charset refusal"
        );
    } else {
        assert!(refused.is_none(), "1 to 32 clean scalars are accepted");
    }
    kani::cover!(count == 32 && refused.is_none(), "32 scalars are accepted");
    kani::cover!(
        count == 33 && forbidden && matches!(refused, Some(identifier::Refusal::Length(33))),
        "length wins over a forbidden scalar"
    );
    kani::cover!(count == 0, "the empty text is reachable");
    kani::cover!(
        matches!(refused, Some(identifier::Refusal::Charset)),
        "a charset refusal is reachable"
    );
}
