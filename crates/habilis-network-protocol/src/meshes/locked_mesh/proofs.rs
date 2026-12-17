//! Kani proofs of the join decision of a locked mesh.

use crate::meshes::UnlockError;
use crate::meshes::locked_mesh::{self, UnlockRule};

/// The decision of `unlock`, before any password is stretched: an invite-only id is refused first,
/// whatever the password; otherwise the id and the joiner must agree on a password, and a password
/// on both sides goes on to the check with the verifier and the password it was given, both in hand.
#[kani::proof]
fn unlock_refuses_invite_only_first_and_hands_both_secrets_to_the_check() {
    let invite_only: bool = kani::any();
    let verifier: u8 = kani::any();
    let password: u8 = kani::any();
    let has_verifier: bool = kani::any();
    let has_password: bool = kani::any();
    let expected = has_verifier.then_some(&verifier);
    let given = has_password.then_some(&password);

    let rule = locked_mesh::unlock_rule(invite_only, expected, given);

    if invite_only {
        assert_eq!(
            rule,
            Err(UnlockError::InviteOnly),
            "invite-only is refused before the password counts"
        );
    } else if has_verifier && has_password {
        assert_eq!(
            rule,
            Ok(UnlockRule::Verify {
                expected: &verifier,
                password: &password
            }),
            "both secrets reach the check"
        );
    } else if has_verifier {
        assert_eq!(
            rule,
            Err(UnlockError::PasswordRequired),
            "an id with a password wants one"
        );
    } else if has_password {
        assert_eq!(
            rule,
            Err(UnlockError::NoPassword),
            "an id with no password refuses one"
        );
    } else {
        assert_eq!(
            rule,
            Ok(UnlockRule::Open),
            "no password on either side is an open mesh"
        );
    }
    kani::cover!(
        matches!(rule, Ok(UnlockRule::Verify { .. })),
        "a password to verify is reachable"
    );
    kani::cover!(
        rule == Err(UnlockError::NoPassword),
        "an unneeded password is reachable"
    );
    kani::cover!(
        rule == Err(UnlockError::InviteOnly) && has_password,
        "invite-only with a password is reachable"
    );
}
