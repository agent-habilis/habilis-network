//! Kani proofs of the watermark of a nickname.

use habilis_network_protocol::UnixSecs;

use crate::lifecycle::name_step::{NameClaim, NameStep, name_step};

/// A frame takes the nickname exactly when it is an ordinary frame and its stamp is later than the watermark, or there is no
/// watermark; and the watermark after the step is never lower than before, so a goodbye, a stamp far ahead and a stored copy
/// all leave it where it is.
#[kani::proof]
fn the_watermark_of_a_nickname_only_rises_and_only_an_ordinary_newer_frame_moves_it() {
    let has_held: bool = kani::any();
    let held_secs: i64 = kani::any();
    let incoming_secs: i64 = kani::any();
    let held = has_held.then_some(UnixSecs::from(held_secs));
    let incoming = UnixSecs::from(incoming_secs);
    let claims = [NameClaim::Goodbye, NameClaim::FarAhead, NameClaim::Ordinary];
    let which: usize = kani::any();
    kani::assume(which < 3);
    let claim = claims[which];

    let step = name_step(held, incoming, claim);

    let newer = held.is_none_or(|newest| incoming > newest);
    assert!(
        (step == NameStep::Take) == (claim == NameClaim::Ordinary && newer),
        "a frame took the nickname that is not an ordinary frame later than the watermark"
    );
    let after = if step == NameStep::Take {
        Some(incoming)
    } else {
        held
    };
    if let (Some(before), Some(now)) = (held, after) {
        assert!(now >= before, "the watermark of a nickname fell");
    }
    kani::cover!(
        step == NameStep::Take && has_held,
        "a newer frame moves the watermark"
    );
    kani::cover!(
        step == NameStep::Keep && claim == NameClaim::Ordinary && has_held,
        "a stored copy"
    );
    kani::cover!(
        claim == NameClaim::FarAhead && newer,
        "a stamp far ahead that is newer"
    );
    kani::cover!(
        claim == NameClaim::Goodbye && newer,
        "a goodbye that is newer"
    );
}
