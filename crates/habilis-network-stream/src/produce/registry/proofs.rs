//! Kani proofs of the one consumer slot of a stream.

use crate::code;
use crate::produce::registry::{self, SecretCheck, Slot};

/// A wrong secret and an id that is not open get the same answer, `UNKNOWN`, and a wrong secret leaves
/// the slot as it was, taken or free: a stranger learns nothing about which streams exist or which
/// are taken, and cannot spend a slot.
#[kani::proof]
fn a_wrong_secret_learns_nothing_and_leaves_the_slot_alone() {
    let mut slot: Slot<u8> = if kani::any() {
        Slot::Free(kani::any())
    } else {
        Slot::Taken
    };
    let before = slot;

    let wrong = registry::claim_slot(Some((SecretCheck::Differs, &mut slot)));
    let no_entry: Option<(SecretCheck, &mut Slot<u8>)> = None;
    let unopened = registry::claim_slot(no_entry);

    assert_eq!(
        wrong,
        Err(code::UNKNOWN),
        "a wrong secret gets the unknown answer"
    );
    assert_eq!(
        unopened,
        Err(code::UNKNOWN),
        "an id that is not open gets the same answer"
    );
    assert_eq!(slot, before, "a wrong secret leaves the slot as it was");
    kani::cover!(
        before == Slot::Taken,
        "a wrong secret on a taken stream is reachable"
    );
    kani::cover!(
        before != Slot::Taken,
        "a wrong secret on a free stream is reachable"
    );
}

/// The right secret takes the slot once: the consumer gets what the slot held, the slot is empty
/// afterwards, and the next claim, even with the right secret, is told `TAKEN`.
#[kani::proof]
fn the_right_secret_takes_the_slot_once() {
    let held: u8 = kani::any();
    let mut slot: Slot<u8> = if kani::any() {
        Slot::Free(held)
    } else {
        Slot::Taken
    };
    let was_free = slot != Slot::Taken;

    let first = registry::claim_slot(Some((SecretCheck::Matches, &mut slot)));
    let second = registry::claim_slot(Some((SecretCheck::Matches, &mut slot)));

    if was_free {
        assert_eq!(first, Ok(held), "the free slot goes to the consumer");
    } else {
        assert_eq!(first, Err(code::TAKEN), "a taken stream says taken");
    }
    assert_eq!(second, Err(code::TAKEN), "no second consumer gets the slot");
    assert!(slot == Slot::Taken, "the slot is taken after a claim");
    kani::cover!(was_free, "a claim on a free slot is reachable");
    kani::cover!(!was_free, "a claim on a taken slot is reachable");
}
