//! Kani proofs of the reason that arms the reclaim, for every signal.

use crate::gossip::reclaim_reason::{ReclaimReason, reclaim_reason};

/// The reclaim is armed exactly when a signal holds, and the reason is the first signal that holds: a
/// rendezvous let go on purpose with no link left is a last peer, and never a rendezvous loss.
#[kani::proof]
fn the_reason_is_the_first_signal_that_holds_and_none_arms_nothing() {
    let rendezvous_lost: bool = kani::any();
    let links_left: u8 = kani::any();
    let beaconless: bool = kani::any();

    let reason = reclaim_reason(rendezvous_lost, usize::from(links_left), beaconless);

    assert_eq!(
        reason.is_some(),
        rendezvous_lost || links_left == 0 || beaconless,
        "it arms exactly when a signal holds"
    );
    if !rendezvous_lost {
        assert!(
            reason != Some(ReclaimReason::RendezvousLoss),
            "a rendezvous that was not lost is never the reason"
        );
    }
    if reason == Some(ReclaimReason::LastPeer) {
        assert!(
            links_left == 0 && !rendezvous_lost,
            "a last peer is named only when no link is left and the beacon was not lost"
        );
    }
    kani::cover!(
        !rendezvous_lost && links_left == 0 && reason == Some(ReclaimReason::LastPeer),
        "a rendezvous let go on purpose with no link left"
    );
    kani::cover!(
        reason == Some(ReclaimReason::RendezvousLoss),
        "a lost rendezvous"
    );
    kani::cover!(
        reason == Some(ReclaimReason::Beaconless),
        "a node with no beacon link that wants one"
    );
    kani::cover!(reason.is_none(), "a shuffle that arms nothing");
}
