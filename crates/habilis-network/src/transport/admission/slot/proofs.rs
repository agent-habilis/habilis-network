//! Kani proofs of the slot of a peer in the admission table, with `u8` for the handle of a task and `()` for the
//! failure of a round.

use crate::transport::admission::{Preempted, Round, RoundState, Side, Slot};

/// A slot with no round: nothing is held.
fn empty() -> Slot<u8, u8, ()> {
    Slot::new()
}

/// A guard of a round that was given up never drops the round that took its place: the first round is
/// given up (or released and replaced), a second round takes the slot, and then the first guard lets go.
#[kani::proof]
fn a_stale_release_never_drops_a_newer_round() {
    let mut slot = empty();
    let outgoing: Side = kani::any();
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
        matches!(
            slot.state,
            RoundState::Offering(Round::Admitted) | RoundState::Answering(Round::Admitted)
        ),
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
        matches!(
            slot.state,
            RoundState::Offering(Round::Admitted) | RoundState::Answering(Round::Admitted)
        ),
        "the newer round is as it was"
    );
    assert_eq!(
        slot.track(second, 2),
        None,
        "a task of the round that holds the slot is recorded"
    );
    assert!(
        matches!(
            slot.state,
            RoundState::Offering(Round::Running(2)) | RoundState::Answering(Round::Running(2))
        ),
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
        !slot.state.is_held() && !slot.state.is_offering(),
        "the slot has no round and no offer"
    );
    assert!(
        !slot.epoch.holds(epoch),
        "no guard of the given-up round holds the slot"
    );
    kani::cover!(running, "a running round given up");
    kani::cover!(!running, "an admitted round given up");
}

/// An offer of the peer gives up an offer of this node, and never an answer: an answer that holds the
/// slot stays, and the slot is untouched; an offer is given up, with its task handed back, a new epoch, and a slot
/// with no round. The slot has one round in one role, so no state of it is an offer with no round.
#[kani::proof]
fn a_peers_offer_gives_up_an_offer_and_never_an_answer() {
    let mut slot = empty();
    let side: Side = kani::any();
    let outgoing = side == Side::Offering;
    let epoch = slot.begin(side);
    let running: bool = kani::any();
    if running {
        assert_eq!(
            slot.track(epoch, 3),
            None,
            "the task of the round is recorded"
        );
    }

    let given_up = slot.preempt_offer();

    if outgoing {
        assert_eq!(
            given_up,
            Preempted::GivenUp(if running { Some(3) } else { None }),
            "an offer is given up, with its task handed back if it ran"
        );
        assert!(
            !slot.state.is_held(),
            "the slot is free after an offer is given up"
        );
        assert!(
            !slot.epoch.holds(epoch),
            "no guard of the offer holds the slot"
        );
    } else {
        assert_eq!(given_up, Preempted::Kept, "an answer is never given up");
        assert!(
            slot.state.is_held() && !slot.state.is_offering(),
            "the answer still holds the slot"
        );
        assert!(
            slot.epoch.holds(epoch),
            "the guard of the answer still holds the slot"
        );
    }
    kani::cover!(outgoing && running, "a running offer given up is reachable");
    kani::cover!(
        !outgoing && running,
        "a running answer that stays is reachable"
    );
}

/// A newer offer of the peer gives up an answer of this node, and never an offer: the task of the answer is handed back,
/// no guard of it holds the slot, and the next answer takes a free slot. An offer that holds the slot stays as it is.
#[kani::proof]
fn a_newer_offer_of_the_peer_gives_up_an_answer_and_never_an_offer() {
    let mut slot = empty();
    let side: Side = kani::any();
    let answers = side == Side::Answering;
    let epoch = slot.begin(side);
    let running: bool = kani::any();
    if running {
        assert_eq!(
            slot.track(epoch, 5),
            None,
            "the task of the round is recorded"
        );
    }

    let given_up = slot.supersede_answer();

    if answers {
        assert_eq!(
            given_up,
            Preempted::GivenUp(if running { Some(5) } else { None }),
            "an answer is given up, with its task handed back if it ran"
        );
        assert!(
            !slot.state.is_held() && !slot.epoch.holds(epoch),
            "the slot is free, and the guard of the older answer holds nothing"
        );
        let newer = slot.begin(Side::Answering);
        assert!(
            !slot.release(epoch) && slot.epoch.holds(newer),
            "the older answer ends later and leaves the newer one in its place"
        );
    } else {
        assert_eq!(given_up, Preempted::Kept, "an offer is never given up here");
        assert!(
            slot.state.is_offering() && slot.epoch.holds(epoch),
            "the offer still holds the slot"
        );
    }
    kani::cover!(answers && running, "a running answer given up is reachable");
    kani::cover!(
        !answers && running,
        "a running offer that stays is reachable"
    );
}

/// Two ends offer to each other at once. The end whose offer stands keeps it; the other gives its offer up
/// when it sees the offer of the peer, and answers it. Each end then has one round, in complementary roles:
/// one offers and the other answers, never two offers and never two answers.
#[kani::proof]
fn two_ends_that_cross_offers_end_with_one_offering_and_one_answering() {
    let mut lower = empty();
    let mut higher = empty();
    let lower_epoch = lower.begin(Side::Offering);
    let higher_epoch = higher.begin(Side::Offering);

    let higher_gave_up = higher.preempt_offer();
    let higher_answer_epoch = higher.begin(Side::Answering);

    assert!(
        matches!(higher_gave_up, Preempted::GivenUp(_)),
        "the end that yields gives its offer up"
    );
    assert!(
        lower.state.is_offering() && lower.epoch.holds(lower_epoch),
        "the offer of the lower end stands"
    );
    assert!(
        higher.state.is_held()
            && !higher.state.is_offering()
            && higher.epoch.holds(higher_answer_epoch),
        "the higher end answers"
    );
    assert!(
        !higher.epoch.holds(higher_epoch),
        "the guard of the offer that was given up holds nothing"
    );
    kani::cover!(
        matches!(higher_gave_up, Preempted::GivenUp(_)),
        "a crossing is reachable"
    );
}
