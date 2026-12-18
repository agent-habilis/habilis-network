//! Kani proofs of how a failed unicast send becomes a verdict.

use std::time::Duration;

use crate::transport::pool::SendFault;
use crate::transport::send::send_verdict::SendVerdict;

/// A fault of each phase of the sender. The commit is the line: the verdict of a fault before it is
/// `NotDelivered` (the peer never takes the frame, so a second send is safe), the verdict of a fault after it
/// is `Unconfirmed` (the peer can have taken it), and any other error, a dial that failed, is certain.
#[kani::proof]
fn a_fault_before_the_commit_is_not_delivered_and_one_after_it_is_unconfirmed() {
    let which: u8 = kani::any_where(|which: &u8| *which < 6);
    let fault = match which {
        0 => Some(SendFault::NotTaken),
        1 => Some(SendFault::LostBeforeCommit(String::new())),
        2 => Some(SendFault::TimedOutBeforeCommit {
            step: "no stream was opened",
            after: Duration::ZERO,
        }),
        3 => Some(SendFault::LostAfterCommit(String::new())),
        4 => Some(SendFault::TimedOutAfterCommit(Duration::ZERO)),
        _ => None,
    };

    let verdict = SendVerdict::after_fault(fault.as_ref(), String::new());

    let after_commit = matches!(which, 3 | 4);
    assert_eq!(
        matches!(verdict, SendVerdict::Unconfirmed(_)),
        after_commit,
        "only a fault after the commit is not confirmed"
    );
    assert_eq!(
        matches!(verdict, SendVerdict::NotDelivered(_)),
        !after_commit,
        "every other failure is certain: the peer never takes the frame"
    );
    assert!(
        !matches!(verdict, SendVerdict::Delivered),
        "a failed send is never delivered"
    );
    if let Some(fault) = &fault {
        assert_eq!(fault.committed(), after_commit, "the fault knows its phase");
        if which == 0 {
            assert!(
                !fault.committed(),
                "a peer that said no is before the commit"
            );
        }
    }
    kani::cover!(
        matches!(verdict, SendVerdict::Unconfirmed(_)),
        "an unconfirmed send is reachable"
    );
    kani::cover!(which == 0, "a peer that said no is reachable");
    kani::cover!(
        which == 5,
        "an error that is no fault of the send is reachable"
    );
}
