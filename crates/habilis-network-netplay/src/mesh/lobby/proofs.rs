//! Kani proofs of how a lobby takes up a proposed match.

use std::array;

use crate::mesh::lobby::{Epoch, MAX_EPOCH_STEP, Proposal, SessionId};
use habilis_network::protocol::js_int;

/// The most keys a proposal holds in a proof, and the keys a proof draws them from.
const MOST_PLAYERS: usize = 3;

/// A proposal that owns its roster, so a proof can hold it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Owned {
    epoch: u64,
    session_id: u64,
    keys: [u8; MOST_PLAYERS],
    length: usize,
}

impl Owned {
    fn any() -> Self {
        Self {
            // A value of the wire: an epoch and a session id are at most the bound that a JavaScript number holds, and the wire refuses more.
            epoch: kani::any_where(|epoch: &u64| *epoch <= js_int::MAX_SAFE_INTEGER),
            session_id: kani::any_where(|id: &u64| *id <= js_int::MAX_SAFE_INTEGER),
            keys: array::from_fn(|_| kani::any_where(|key: &u8| *key < 3)),
            length: kani::any_where(|length: &usize| *length <= MOST_PLAYERS),
        }
    }

    fn proposal(&self) -> Proposal<'_, u8> {
        Proposal {
            epoch: Epoch::new(self.epoch),
            session_id: SessionId::new(self.session_id),
            players: &self.keys[..self.length],
        }
    }
}

/// Whether two holders hold the same match: the epoch, the session id and the roster, without the
/// keys past the roster.
fn same_match(left: Option<Owned>, right: Option<Owned>) -> bool {
    match (left, right) {
        (Some(one), Some(other)) => {
            one.epoch == other.epoch
                && one.session_id == other.session_id
                && one.keys[..one.length] == other.keys[..other.length]
        }
        (None, None) => true,
        (Some(_), None) | (None, Some(_)) => false,
    }
}

/// What `me` holds after a proposal arrives: the proposal when it is taken up, else what it held.
fn arrive(me: u8, held: Option<Owned>, arriving: &Owned) -> Option<Owned> {
    let held_proposal: Option<Proposal<'_, u8>> = held.as_ref().map(Owned::proposal);
    match arriving.proposal().accepted_by(&me, held_proposal.as_ref()) {
        Some(_) => Some(*arriving),
        None => held,
    }
}

/// Two proposals reach a peer in either order and it holds the same match after both, whatever they
/// say: a real match, a match that is not (epoch 0, one player, a repeated or unsorted roster), a match
/// the peer is not in, or two that share an epoch and a session id.
#[kani::proof]
#[kani::unwind(8)]
fn the_order_that_two_proposals_arrive_in_does_not_decide_the_match() {
    let me: u8 = kani::any_where(|key: &u8| *key < 3);
    let first = Owned::any();
    let second = Owned::any();
    // Two honest proposals of one moment name epochs within a step of each other; two far apart settle by the order that they arrive in.
    kani::assume(first.epoch <= MAX_EPOCH_STEP && second.epoch <= MAX_EPOCH_STEP);

    let one_way: Option<Owned> = arrive(me, arrive(me, None, &first), &second);
    let other_way: Option<Owned> = arrive(me, arrive(me, None, &second), &first);

    assert!(
        same_match(one_way, other_way),
        "the peer holds the same match after both proposals"
    );
    kani::cover!(
        one_way.is_some() && first.epoch == second.epoch,
        "a tie on the epoch"
    );
    kani::cover!(
        first.epoch == second.epoch
            && first.session_id == second.session_id
            && first.length == second.length
            && first.keys != second.keys,
        "a tie on the epoch and the session id with two rosters"
    );
    kani::cover!(one_way.is_none(), "neither proposal is taken up");
}

/// Two peers that are in both proposals hold the same match after both, so they agree.
#[kani::proof]
#[kani::unwind(8)]
fn two_peers_in_both_proposals_hold_the_same_match() {
    let me: u8 = kani::any_where(|key: &u8| *key < 3);
    let you: u8 = kani::any_where(|key: &u8| *key < 3);
    let first = Owned::any();
    let second = Owned::any();
    // Two honest proposals of one moment name epochs within a step of each other; two far apart settle by the order that they arrive in.
    kani::assume(first.epoch <= MAX_EPOCH_STEP && second.epoch <= MAX_EPOCH_STEP);
    let first_players = first.proposal().players;
    let second_players = second.proposal().players;
    let in_both: bool = first_players.contains(&me)
        && first_players.contains(&you)
        && second_players.contains(&me)
        && second_players.contains(&you);
    kani::assume(in_both);

    let mine: Option<Owned> = arrive(me, arrive(me, None, &first), &second);
    let yours: Option<Owned> = arrive(you, arrive(you, None, &first), &second);

    assert!(same_match(mine, yours), "the two peers agree on the match");
    kani::cover!(mine.is_some() && me != you, "two peers hold a match");
}

/// A proposal that is taken up is a real match: it counts from 1, has two players or more, is sorted
/// with no key twice, and its handle is the position of the peer in it.
#[kani::proof]
#[kani::unwind(8)]
fn a_proposal_that_is_taken_up_is_a_real_match_with_the_handle_of_the_peer() {
    let me: u8 = kani::any_where(|key: &u8| *key < 3);
    let owned = Owned::any();
    let proposal = owned.proposal();

    let handle = proposal.accepted_by(&me, None);

    if let Some(position) = handle {
        assert!(owned.epoch >= 1, "a match counts from 1");
        assert!(owned.length >= 2, "a match has two players");
        assert!(
            owned.keys[..owned.length]
                .windows(2)
                .all(|pair| pair[0] < pair[1]),
            "the roster is sorted with no key twice"
        );
        assert_eq!(
            owned.keys[position], me,
            "the handle is the position of the peer"
        );
    }
    kani::cover!(
        handle.is_none()
            && owned.length >= 2
            && owned.epoch >= 1
            && !owned.keys[..owned.length].contains(&me),
        "a match that leaves this peer out"
    );
    kani::cover!(handle.is_some(), "a proposal is taken up");
    kani::cover!(
        handle.is_none() && owned.length >= 2,
        "a proposal is refused"
    );
}

/// An epoch is never above the bound that a `JavaScript` number holds, the epoch after any epoch is never smaller, and the last epoch is followed by itself.
#[kani::proof]
fn the_next_epoch_never_leaves_the_bound_or_goes_back() {
    let number: u64 = kani::any();

    let epoch = Epoch::new(number);
    let next = epoch.next();

    assert_eq!(
        epoch.get(),
        number.min(js_int::MAX_SAFE_INTEGER),
        "an epoch above the bound is the last epoch"
    );
    assert!(next.get() >= epoch.get(), "an epoch never goes back");
    assert_eq!(
        next.get(),
        if epoch.get() == js_int::MAX_SAFE_INTEGER {
            js_int::MAX_SAFE_INTEGER
        } else {
            epoch.get() + 1
        },
        "the next epoch is one more, and the last is followed by itself"
    );
    kani::cover!(epoch.get() == js_int::MAX_SAFE_INTEGER, "the last epoch");
    kani::cover!(epoch.get() < js_int::MAX_SAFE_INTEGER, "an ordinary epoch");
    kani::cover!(
        number > js_int::MAX_SAFE_INTEGER,
        "a number above the bound"
    );
}

/// A session id is never above the bound, whatever hash it is made of.
#[kani::proof]
fn a_session_id_is_within_the_bound() {
    let hash: u64 = kani::any();

    let id = SessionId::new(hash);

    assert!(
        id.get() <= js_int::MAX_SAFE_INTEGER,
        "the id fits a JavaScript number"
    );
    assert_eq!(
        id.get(),
        hash & js_int::MAX_SAFE_INTEGER,
        "the id is the low 53 bits"
    );
    kani::cover!(hash > js_int::MAX_SAFE_INTEGER, "a hash that is masked");
    kani::cover!(hash == id.get(), "a hash that is kept");
}

/// A proposal is taken up only if it names an epoch within the step of the held one, whoever sent it: no proposal that
/// the lobby adopts grants the right to name a far epoch to the next one.
#[kani::proof]
#[kani::unwind(8)]
fn a_proposal_past_the_step_is_never_taken_up() {
    let me: u8 = kani::any_where(|key: &u8| *key < 3);
    let held = Owned::any();
    let arriving = Owned::any();
    let held_proposal = held.proposal();
    let arriving_proposal = arriving.proposal();
    let has_held: bool = kani::any();
    let held_ref = has_held.then_some(&held_proposal);
    let held_epoch = if has_held { held.epoch } else { 0 };

    let taken = arriving_proposal.accepted_by(&me, held_ref);

    if taken.is_some() {
        assert!(
            arriving.epoch <= held_epoch.saturating_add(MAX_EPOCH_STEP),
            "a proposal that is taken up names an epoch within the step of the held one"
        );
    }
    kani::cover!(taken.is_some(), "a proposal within the step is taken up");
    kani::cover!(
        taken.is_none() && arriving.epoch > held_epoch.saturating_add(MAX_EPOCH_STEP),
        "a proposal past the step is refused"
    );
}
