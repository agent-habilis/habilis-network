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
