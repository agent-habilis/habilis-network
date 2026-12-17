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

/// The display reserved scalars, the bidi controls and every ASCII control are forbidden in both
/// kinds of name, and a plain ASCII letter or digit never is.
#[kani::proof]
fn the_unsafe_scalars_are_forbidden_and_letters_are_not() {
    let scalar: char = kani::any();

    if matches!(
        scalar,
        '<' | '>' | '#' | '\u{202E}' | '\u{200E}' | '\u{2066}' | '\u{061C}'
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
}

/// The refusal of an identifier of up to two scalars: none for one or two clean scalars, a length
/// for the empty text, and a charset for a forbidden scalar. The length is checked first.
#[kani::proof]
#[kani::unwind(4)]
fn a_short_identifier_is_refused_by_length_then_by_charset() {
    let scalars: [char; 2] = [kani::any(), kani::any()];
    let count: usize = kani::any_where(|count: &usize| *count <= scalars.len());
    let chars = scalars[..count].iter().copied();

    let refused = identifier::refusal(chars, identifier::is_forbidden);

    let forbidden = scalars[..count]
        .iter()
        .any(|scalar| identifier::is_forbidden(*scalar));
    match refused {
        Some(identifier::Refusal::Length(length)) => {
            assert_eq!(count, 0, "only the empty text is out of the length bounds");
            assert_eq!(length, count, "the length refusal reports the count");
        }
        Some(identifier::Refusal::Charset) => {
            assert!(
                count >= 1 && forbidden,
                "a charset refusal names a forbidden scalar"
            );
        }
        None => {
            assert!(
                count >= 1 && !forbidden,
                "an accepted text is not empty and clean"
            );
        }
    }
    kani::cover!(refused.is_none(), "an accepted identifier is reachable");
    kani::cover!(count == 0, "the empty text is reachable");
    kani::cover!(forbidden, "a forbidden scalar is reachable");
}
