//! Kani proofs of the slot of a peer in the admission table, with `u8` for the handle of a task.

use crate::transport::admission::{Round, Slot};

/// A slot with no round: nothing is held.
fn empty() -> Slot<u8, u8> {
    Slot::new()
}

/// A guard of a round that was given up never drops the round that took its place: the first round is
/// given up (or released and replaced), a second round takes the slot, and then the first guard lets go.
#[kani::proof]
fn a_stale_release_never_drops_a_newer_round() {
    let mut slot = empty();
    let outgoing: bool = kani::any();
    let given_up_by_cancel: bool = kani::any();
    let first = slot.begin(outgoing);
    if given_up_by_cancel {
        let _ = slot.end_round();
    } else {
        assert!(
            slot.release(first),
            "the guard of the round that holds the slot lets it go"
        );
    }
    let second = slot.begin(kani::any());

    let dropped_by_stale = slot.release(first);

    assert!(
        !dropped_by_stale,
        "the guard of the older round does not hold the slot"
    );
    assert!(
        matches!(slot.round, Some(Round::Admitted)),
        "the newer round still holds the slot after the stale guard let go"
    );
    assert!(
        slot.release(second),
        "the guard of the newer round does hold it"
    );
    kani::cover!(given_up_by_cancel, "a round given up for another");
    kani::cover!(
        !given_up_by_cancel,
        "a round that ended and a new one that began"
    );
}

/// A task that is spawned for a round that was given up is not recorded: it comes back to be cancelled, and the
/// newer round keeps its state; a task of the round that holds the slot is recorded.
#[kani::proof]
fn a_stale_track_is_cancelled_and_never_replaces_a_newer_round() {
    let mut slot = empty();
    let first = slot.begin(kani::any());
    let _ = slot.end_round();
    let second = slot.begin(kani::any());

    let stale = slot.track(first, 1);

    assert_eq!(
        stale,
        Some(1),
        "a task of a round given up is handed back to be cancelled"
    );
    assert!(
        matches!(slot.round, Some(Round::Admitted)),
        "the newer round is as it was"
    );
    assert_eq!(
        slot.track(second, 2),
        None,
        "a task of the round that holds the slot is recorded"
    );
    assert!(
        matches!(slot.round, Some(Round::Running(2))),
        "the recorded task is the one of the holding round"
    );
    kani::cover!(stale.is_some(), "a stale task");
}

/// Giving up a round hands back the task that ran, once, and leaves the slot with no round, no offer, and an epoch
/// that no earlier guard names.
#[kani::proof]
fn giving_up_a_round_hands_back_its_task_and_moves_the_epoch() {
    let mut slot = empty();
    let epoch = slot.begin(kani::any());
    let running: bool = kani::any();
    if running {
        assert_eq!(
            slot.track(epoch, 7),
            None,
            "the task of the round is recorded"
        );
    }

    let handed_back = slot.end_round();

    assert_eq!(
        handed_back,
        if running { Some(7) } else { None },
        "the task is handed back exactly when it ran"
    );
    assert!(
        slot.round.is_none() && !slot.outgoing,
        "the slot has no round and no offer"
    );
    assert!(
        !slot.epoch.holds(epoch),
        "no guard of the given-up round holds the slot"
    );
    kani::cover!(running, "a running round given up");
    kani::cover!(!running, "an admitted round given up");
}
