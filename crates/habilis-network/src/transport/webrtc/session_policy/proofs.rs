//! Kani proofs of when a session is wanted, and who waits for the offer.

use crate::transport::probe::PathKind;
use crate::transport::webrtc::session_policy;

/// Two nodes of one pair never both wait for the offer: only the higher id waits, so one of them always
/// offers. Each node reads its own frame, path and proof, so the inputs of the two are independent.
#[kani::proof]
fn two_nodes_of_a_pair_never_both_wait_for_the_offer() {
    let higher_frame_held: bool = kani::any();
    let higher_kind: Option<PathKind> = kani::any();
    let higher_proven: bool = kani::any();
    let lower_frame_held: bool = kani::any();
    let lower_kind: Option<PathKind> = kani::any();
    let lower_proven: bool = kani::any();

    let higher_waits =
        session_policy::waits_for_the_offer(true, higher_frame_held, higher_kind, higher_proven);
    let lower_waits =
        session_policy::waits_for_the_offer(false, lower_frame_held, lower_kind, lower_proven);

    assert!(
        !(higher_waits && lower_waits),
        "a pair with both ends waiting for the other's offer would never get a session"
    );
    kani::cover!(higher_waits, "the higher id waits");
    kani::cover!(
        !higher_waits && higher_frame_held,
        "a held frame makes the higher id offer"
    );
}
