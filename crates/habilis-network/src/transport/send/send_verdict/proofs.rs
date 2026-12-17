//! Kani proofs of the join of two sends of one frame.

use crate::transport::send::send_verdict::SendVerdict;

/// A fault after the commit is never downgraded: when the first send committed the frame, a second send that
/// did not deliver is unconfirmed, whatever it said; a second send that delivered is not; and a first send
/// that did not commit never makes the result unconfirmed.
#[kani::proof]
fn a_commit_is_never_downgraded_by_the_second_send() {
    let first_committed: bool = kani::any();
    let second_delivered: bool = kani::any();

    let unconfirmed = SendVerdict::unconfirms(first_committed, second_delivered);

    assert_eq!(
        unconfirmed,
        first_committed && !second_delivered,
        "the join is unconfirmed exactly when a commit was followed by a send that did not deliver"
    );
    kani::cover!(unconfirmed, "a commit followed by a failed second send");
    kani::cover!(
        first_committed && second_delivered && !unconfirmed,
        "a second send that delivers settles the frame"
    );
    kani::cover!(
        !first_committed && !second_delivered && !unconfirmed,
        "a certain first fault lets the second fault stand"
    );
}
