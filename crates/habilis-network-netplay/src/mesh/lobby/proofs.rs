//! Kani proofs of how a lobby takes up a proposed match.

use std::array;

use crate::mesh::lobby::{Epoch, MAX_EPOCH_STEP, Proposal, Sender, SessionId};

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
            epoch: kani::any(),
            session_id: kani::any(),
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
    match arriving
        .proposal()
        .accepted_by(&me, held_proposal.as_ref(), Sender::Member)
    {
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

    let handle = proposal.accepted_by(&me, None, Sender::Member);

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

/// The epoch after any epoch is never smaller, and the last epoch is followed by itself.
#[kani::proof]
fn the_next_epoch_never_overflows_or_goes_back() {
    let number: u64 = kani::any();

    let next = Epoch::new(number).next();

    assert!(next.get() >= number, "an epoch never goes back");
    assert_eq!(
        next.get(),
        if number == u64::MAX {
            u64::MAX
        } else {
            number + 1
        },
        "the next epoch is one more, and the last is followed by itself"
    );
    kani::cover!(number == u64::MAX, "the last epoch");
    kani::cover!(number < u64::MAX, "an ordinary epoch");
}

/// A stranger's proposal is taken up only if it names an epoch within the step of the held one, and a
/// member's proposal is never refused for how far ahead its epoch is: a member of the roster outranks
/// by epoch alone, so only the real-match, membership and rank rules decide.
#[kani::proof]
#[kani::unwind(8)]
fn a_stranger_is_held_to_the_step_and_a_member_is_not() {
    let me: u8 = kani::any_where(|key: &u8| *key < 3);
    let held = Owned::any();
    let arriving = Owned::any();
    let held_proposal = held.proposal();
    let arriving_proposal = arriving.proposal();
    let has_held: bool = kani::any();
    let held_ref = has_held.then_some(&held_proposal);
    let held_epoch = if has_held { held.epoch } else { 0 };

    let by_stranger = arriving_proposal.accepted_by(&me, held_ref, Sender::Stranger);
    let by_member = arriving_proposal.accepted_by(&me, held_ref, Sender::Member);

    if by_stranger.is_some() {
        assert!(
            arriving.epoch <= held_epoch.saturating_add(MAX_EPOCH_STEP),
            "a stranger names an epoch within the step of the held one"
        );
        assert_eq!(
            by_stranger, by_member,
            "a stranger within the step is judged as a member"
        );
    }
    if arriving.epoch > held_epoch.saturating_add(MAX_EPOCH_STEP) {
        assert!(by_stranger.is_none(), "a stranger past the step is refused");
    }
    kani::cover!(
        by_member.is_some() && by_stranger.is_none(),
        "a member's far proposal is taken, a stranger's is not"
    );
    kani::cover!(
        by_stranger.is_some(),
        "a stranger within the step is taken up"
    );
    kani::cover!(
        by_member.is_none() && arriving.epoch > held_epoch.saturating_add(MAX_EPOCH_STEP),
        "far and refused for another reason"
    );
}
