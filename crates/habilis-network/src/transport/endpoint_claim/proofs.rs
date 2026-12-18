//! Kani proofs of the claim of an endpoint, for every stamp and every holder.

use crate::transport::endpoint_claim::{EndpointClaim, OtherHolders};

/// A symbolic set of other holders.
fn any_others() -> OtherHolders {
    let kind: u8 = kani::any();
    kani::assume(kind < 3);
    match kind {
        0 => OtherHolders::None,
        1 => OtherHolders::NotLive,
        _ => OtherHolders::Live,
    }
}

/// A stamp that is not newer than the stamp of the endpoint never takes it from a live holder, and a newer one
/// always takes it. A holder that is not live is held against nothing.
#[kani::proof]
fn a_stamp_that_is_not_newer_never_displaces_a_live_holder() {
    let held: Option<u8> = if kani::any() { Some(kani::any()) } else { None };
    let stamp: u8 = kani::any();
    let others = any_others();

    let claim = EndpointClaim::of(held, stamp, others);

    let outranked = held.is_some_and(|held| stamp <= held);
    assert_eq!(
        claim == EndpointClaim::Refuse,
        outranked && others == OtherHolders::Live,
        "a claim is refused exactly when its stamp is not newer and a live signer holds the endpoint"
    );
    if let (Some(held), OtherHolders::Live) = (held, others) {
        if stamp > held {
            assert_eq!(
                claim,
                EndpointClaim::Take { stamp },
                "a newer stamp takes it from a live holder"
            );
        }
    }
    kani::cover!(claim == EndpointClaim::Refuse, "a refusal");
    kani::cover!(
        matches!(claim, EndpointClaim::Take { .. }) && outranked,
        "a take by a stamp that is not newer, from a holder that is not live"
    );
}

/// The stamp that the endpoint keeps never goes down while its signer holds it alone, and is the stamp of the new
/// signer when others held it.
#[kani::proof]
fn the_stamp_never_goes_down_while_the_holder_is_alone() {
    let held: Option<u8> = if kani::any() { Some(kani::any()) } else { None };
    let stamp: u8 = kani::any();
    let others = any_others();

    let claim = EndpointClaim::of(held, stamp, others);

    if let EndpointClaim::Take { stamp: kept } = claim {
        if others == OtherHolders::None {
            assert!(
                kept >= stamp && held.is_none_or(|held| kept >= held),
                "a signer that holds it alone never lowers the stamp"
            );
        } else {
            assert_eq!(kept, stamp, "a new signer sets its own stamp");
        }
    }
    kani::cover!(
        others == OtherHolders::None && held.is_some_and(|held| held > stamp),
        "an old stamp of a lone holder"
    );
}
