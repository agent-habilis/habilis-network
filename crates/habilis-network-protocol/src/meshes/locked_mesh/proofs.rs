//! Kani proofs of the join decision of a locked mesh.

use crate::meshes::UnlockError;
use crate::meshes::locked_mesh::{self, UnlockRule};

/// The decision matrix of `unlock`, with no password stretched: an invite-only id is refused first,
/// whatever the password; otherwise the id and the joiner must agree on a password, and only a
/// password on both sides goes on to the check of the verifier.
#[kani::proof]
fn unlock_refuses_invite_only_first_and_otherwise_wants_agreement_on_the_password() {
    let invite_only: bool = kani::any();
    let has_verifier: bool = kani::any();
    let given: bool = kani::any();

    let decision = locked_mesh::unlock_rule(invite_only, has_verifier, given);

    if invite_only {
        assert_eq!(
            decision,
            Err(UnlockError::InviteOnly),
            "an invite-only id is refused before the password counts"
        );
    } else {
        assert_eq!(
            decision,
            match (has_verifier, given) {
                (false, false) => Ok(UnlockRule::Open),
                (false, true) => Err(UnlockError::NoPassword),
                (true, false) => Err(UnlockError::PasswordRequired),
                (true, true) => Ok(UnlockRule::Verify),
            },
            "the four quadrants of the password matrix"
        );
    }
    kani::cover!(
        decision == Ok(UnlockRule::Verify),
        "a password to verify is reachable"
    );
    kani::cover!(
        decision == Err(UnlockError::NoPassword),
        "an unneeded password is reachable"
    );
}
