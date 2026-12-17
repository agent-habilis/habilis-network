//! Kani proofs of the one consumer slot of a stream.

use crate::produce::registry::{self, Claim};

/// One claim: an id that is not open and a wrong secret get the same answer, whatever the slot holds
/// and whether the stream is taken, so a stranger learns nothing about which streams exist; the right
/// secret takes the free slot once and gets `Taken` afterwards, and `Admit` is only ever the answer
/// to a claim that found the slot free.
#[kani::proof]
fn a_wrong_secret_learns_nothing_and_the_right_secret_takes_the_slot_once() {
    let known: bool = kani::any();
    let secret_ok: bool = kani::any();
    let waiting: bool = kani::any();

    let (claim, waiting_after) = registry::claim_step(known, secret_ok, waiting);

    if !known || !secret_ok {
        assert_eq!(claim, Claim::Unknown, "a stranger gets the unknown answer");
        assert_eq!(waiting_after, waiting, "a stranger changes nothing");
    }
    if claim == Claim::Admit {
        assert!(
            known && secret_ok && waiting,
            "only the right secret on a free slot is admitted"
        );
        assert!(!waiting_after, "the admitted consumer takes the slot");
    }
    if known && secret_ok && !waiting {
        assert_eq!(
            claim,
            Claim::Taken,
            "a taken stream says taken to its holder of the secret"
        );
    }
    kani::cover!(claim == Claim::Admit, "an admit is reachable");
    kani::cover!(claim == Claim::Taken, "a taken answer is reachable");
    kani::cover!(
        known && !secret_ok && !waiting,
        "a wrong secret on a taken stream is reachable"
    );
}

/// Two consumers with the right secret in a row: only the first is admitted, since the slot is not
/// free again after a claim.
#[kani::proof]
fn two_consumers_never_both_take_the_slot() {
    let waiting: bool = kani::any();

    let (first, after_first) = registry::claim_step(true, true, waiting);
    let (second, _) = registry::claim_step(true, true, after_first);

    assert!(
        !(first == Claim::Admit && second == Claim::Admit),
        "the slot has one consumer"
    );
    kani::cover!(
        first == Claim::Admit && second == Claim::Taken,
        "the first wins and the second is told taken"
    );
}
