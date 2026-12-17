//! Kani proofs of who waits for the offer of a session.

use crate::transport::probe::PathKind;
use crate::transport::webrtc::session_policy;

/// A pinned spec, not a discovery: this restates the rule of `waits_for_the_offer` beside the six unit rows of the
/// `webrtc` tests, so that a change of the rule must change this line too. Only the higher id waits for the offer, and not when it holds a frame for the peer or when its proof of a
/// direct path is stale (it was proven, and the selected path now reads as the relay or multihop). The policy
/// of one end does not say that the other end offers: each end reads its own path, so the two can disagree,
/// and no property of the pair follows from one end alone.
#[kani::proof]
fn only_the_higher_id_waits_and_not_with_a_held_frame_or_a_stale_proof() {
    let local_is_higher: bool = kani::any();
    let frame_held: bool = kani::any();
    let kind: Option<PathKind> = kani::any();
    let proven: bool = kani::any();

    let waits = session_policy::waits_for_the_offer(local_is_higher, frame_held, kind, proven);

    let proof_lost = proven && matches!(kind, Some(PathKind::Relay | PathKind::Multihop));
    assert_eq!(
        waits,
        local_is_higher && !frame_held && !proof_lost,
        "the higher id waits unless it holds a frame for the peer or its proof of a direct path is lost"
    );
    kani::cover!(waits, "the higher id waits");
    kani::cover!(
        local_is_higher && !waits && frame_held,
        "a held frame makes the higher id offer"
    );
    kani::cover!(
        local_is_higher && !waits && proof_lost,
        "a lost proof makes the higher id offer"
    );
    kani::cover!(!local_is_higher && !waits, "the lower id never waits");
}
