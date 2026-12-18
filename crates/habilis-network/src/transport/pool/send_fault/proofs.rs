//! Kani proofs of the faults of a unicast send, for every phase and cause.

use std::time::Duration;

use crate::transport::pool::send_fault::{SendCause, SendFault, SendPhase};
use crate::transport::send::SendVerdict;

/// A symbolic phase.
fn any_phase() -> SendPhase {
    let kind: u8 = kani::any();
    kani::assume(kind < 4);
    match kind {
        0 => SendPhase::Opening,
        1 => SendPhase::Writing,
        2 => SendPhase::AwaitingHeld,
        _ => SendPhase::Committed,
    }
}

/// A fault is committed exactly when the send was: a loss or a timeout is committed only in the committed phase,
/// and a peer that said no is never committed, whatever the phase. The connection is the cause exactly when the
/// cause is a loss, and a timeout or a no never reads as a lost connection.
#[kani::proof]
fn a_fault_is_committed_exactly_when_the_send_was() {
    let phase = any_phase();
    let kind: u8 = kani::any();
    kani::assume(kind < 3);
    let after = Duration::from_millis(kani::any_where(|ms: &u64| *ms < 1 << 10));
    let cause = match kind {
        0 => SendCause::Lost(String::new()),
        1 => SendCause::TimedOut(after),
        _ => SendCause::SaidNo,
    };

    let fault = SendFault::at(phase, cause);

    assert_eq!(
        fault.committed(),
        phase == SendPhase::Committed && kind < 2,
        "a fault is committed exactly when the send was committed and the peer did not say no"
    );
    assert_eq!(
        fault.connection_lost(),
        kind == 0,
        "the connection is the cause exactly when the cause is a loss"
    );
    assert_eq!(
        matches!(fault, SendFault::NotTaken),
        kind == 2,
        "a peer that said no is the only cause of a frame that was not taken"
    );
    let verdict = SendVerdict::after_fault(Some(&fault), String::new());
    assert_eq!(
        matches!(verdict, SendVerdict::Unconfirmed(_)),
        phase == SendPhase::Committed && kind < 2,
        "a send is unconfirmed exactly when the fault was built in the committed phase and the peer did not say no"
    );
    kani::cover!(fault.committed(), "a committed fault");
    kani::cover!(!fault.committed() && kind < 2, "a fault before the commit");
    kani::cover!(
        kind == 2 && phase == SendPhase::Committed,
        "a no in the committed phase is not committed"
    );
}
