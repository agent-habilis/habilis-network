//! Kani proofs of the faults of a unicast send, for every phase and cause.

use std::time::Duration;

use crate::transport::pool::send_fault::{AfterCause, BeforeCommit, SendCause, SendFault};
use crate::transport::send::SendVerdict;

/// A symbolic phase before the commit.
fn any_phase() -> BeforeCommit {
    let kind: u8 = kani::any();
    match kind % 4 {
        0 => BeforeCommit::Opening,
        1 => BeforeCommit::Writing,
        2 => BeforeCommit::AwaitingHeld,
        _ => BeforeCommit::Finishing,
    }
}

/// A fault is committed exactly when it is built after the commit: a fault before it, for any phase and cause, is not,
/// and a peer that said no is the only cause of a frame that was not taken. The connection is the cause exactly when the
/// cause is a loss. The verdict of a send is unconfirmed exactly when its fault was built after the commit.
#[kani::proof]
fn a_fault_is_committed_exactly_when_the_send_was() {
    let after_commit: bool = kani::any();
    let kind: u8 = kani::any();
    kani::assume(kind < 3);
    let span = Duration::from_millis(kani::any_where(|ms: &u64| *ms < 1 << 10));
    let fault = if after_commit {
        let cause = if kind == 0 {
            AfterCause::Lost(String::new())
        } else {
            AfterCause::TimedOut(span)
        };
        match cause {
            AfterCause::Lost(why) => SendFault::LostAfterCommit(why),
            AfterCause::TimedOut(after) => SendFault::TimedOutAfterCommit(after),
        }
    } else {
        let cause = match kind {
            0 => SendCause::Lost(String::new()),
            1 => SendCause::TimedOut(span),
            _ => SendCause::SaidNo,
        };
        SendFault::before(any_phase(), cause)
    };

    assert_eq!(
        fault.committed(),
        after_commit,
        "a fault is committed exactly when it was built after the commit"
    );
    assert_eq!(
        fault.connection_lost(),
        kind == 0,
        "the connection is the cause exactly when the cause is a loss"
    );
    assert_eq!(
        matches!(fault, SendFault::NotTaken),
        !after_commit && kind == 2,
        "a peer that said no is the only cause of a frame that was not taken, and it says it before the commit"
    );
    let verdict = SendVerdict::after_fault(Some(&fault), String::new());
    assert_eq!(
        matches!(verdict, SendVerdict::Unconfirmed(_)),
        after_commit,
        "a send is unconfirmed exactly when its fault was built after the commit"
    );
    kani::cover!(fault.committed(), "a committed fault");
    kani::cover!(!fault.committed() && kind < 2, "a fault before the commit");
    kani::cover!(matches!(fault, SendFault::NotTaken), "a peer that said no");
}
