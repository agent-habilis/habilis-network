//! One slot of the admission table.

use iroh::endpoint::WeakConnectionHandle;
use std::mem;

use n0_future::task::AbortHandle;

use super::{Round, RoundEpoch, RoundFailure, RoundState, Side};

/// Everything held under one peer. `Abort` is the handle that cancels the task of a round, and `Conn` is the weak
/// handle of a connection, and `Failure` is why the round failed; each is a parameter so that a proof can build a slot
/// without the handles of the network.
#[derive(Debug, Clone)]
pub(crate) struct Slot<Abort = AbortHandle, Conn = WeakConnectionHandle, Failure = RoundFailure> {
    /// The signalling round that holds the negotiation slot, and the role of this node in it.
    pub(crate) state: RoundState<Abort>,
    /// Every QUIC connection to the peer, whatever its protocol or path.
    pub(crate) conns: Vec<Conn>,
    /// Which round holds the slot: a guard releases the slot only if its round still does.
    pub(crate) epoch: RoundEpoch,
    /// The epoch of the last round that was admitted to this slot.
    pub(crate) admitted: RoundEpoch,
    /// Whether the offer that holds the slot reached the peer: its signal connection came up.
    pub(crate) reached: bool,
    /// Where the callers that wait for the round read why it failed. A round that fails takes it along, see
    /// [`Self::fail`]. Each other end leaves it, so a caller that waits on has the failure of the next round.
    pub(crate) failure: Failure,
}

/// Which round of the pair a new round takes the slot from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Claim {
    /// None: the slot must be free. It is the claim of an offer of this node.
    Free,
    /// The answer to an older offer of the peer. The peer has the higher id, so the offer of this node stays.
    FromAnswer,
    /// The answer to an older offer, or the offer of this node: the peer has the lower id, and its offer wins.
    FromAnyRound,
}

/// What an offer of the peer did to the slot.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Preempted<Abort> {
    /// No offer of this node held the slot: nothing changed.
    Kept,
    /// The offer of this node was given up, and the handle of its task if it ran.
    GivenUp(Option<Abort>),
}

impl<Abort, Conn, Failure: Default> Slot<Abort, Conn, Failure> {
    #[cfg(any(kani, test))]
    pub(crate) fn new() -> Self {
        Self::starting_at(RoundEpoch::FIRST)
    }

    /// A slot with no round, whose first round gets the number after `epoch`.
    pub(crate) fn starting_at(epoch: RoundEpoch) -> Self {
        Self {
            state: RoundState::Free,
            conns: Vec::new(),
            epoch,
            admitted: RoundEpoch::FIRST,
            reached: false,
            failure: Failure::default(),
        }
    }

    /// A round takes the slot: it is admitted, and its epoch is the one that its guard names.
    pub(crate) fn begin(&mut self, side: Side) -> RoundEpoch {
        self.state = RoundState::admitted(side);
        self.reached = false;
        self.epoch = self.epoch.next();
        self.admitted = self.epoch;
        self.epoch
    }

    /// The round is given up: the slot has no round, and the next epoch, so that the guard of the round that
    /// went holds nothing. Gives the handle of its task if it was running, for the caller to cancel.
    pub(crate) fn end_round(&mut self) -> Option<Abort> {
        let running = match mem::replace(&mut self.state, RoundState::Free) {
            RoundState::Offering(Round::Running(abort))
            | RoundState::Answering(Round::Running(abort)) => Some(abort),
            RoundState::Offering(Round::Admitted)
            | RoundState::Answering(Round::Admitted)
            | RoundState::Free => None,
        };
        self.epoch = self.epoch.next();
        running
    }

    /// The peer offers while an offer of this node holds the slot: the offer is given up, so that the
    /// offer of the peer is answered. Changes nothing when no offer of this node holds the slot (an answer is
    /// never given up); otherwise it gives the handle of the task of the offer if it ran, for the caller to
    /// cancel.
    pub(crate) fn preempt_offer(&mut self) -> Preempted<Abort> {
        if self.state.is_offering() {
            Preempted::GivenUp(self.end_round())
        } else {
            Preempted::Kept
        }
    }

    /// The peer offers again while an answer of this node holds the slot: a peer runs 1 round at a time, so its older
    /// offer is over, and the answer to it is given up. Changes nothing when no answer of this node holds the slot.
    pub(crate) fn supersede_answer(&mut self) -> Preempted<Abort> {
        if self.state.is_answering() {
            Preempted::GivenUp(self.end_round())
        } else {
            Preempted::Kept
        }
    }

    /// Whether an offer of the peer takes the slot from the round that holds it, as `claim` says.
    pub(crate) fn yields_to(&self, claim: Claim) -> bool {
        match claim {
            Claim::Free => false,
            Claim::FromAnswer => self.state.is_answering(),
            Claim::FromAnyRound => self.state.is_held(),
        }
    }

    /// End the round that yields to `claim` (see [`Self::yields_to`]).
    pub(crate) fn yield_to(&mut self, claim: Claim) -> Preempted<Abort> {
        match claim {
            Claim::Free => Preempted::Kept,
            Claim::FromAnswer => self.supersede_answer(),
            Claim::FromAnyRound => match self.preempt_offer() {
                Preempted::Kept => self.supersede_answer(),
                Preempted::GivenUp(task) => Preempted::GivenUp(task),
            },
        }
    }

    /// The signal connection of the round `epoch` is up. Changes nothing if that round holds the slot no more.
    pub(crate) fn note_reached(&mut self, epoch: RoundEpoch) {
        if self.holds(epoch) {
            self.reached = true;
        }
    }

    /// The round `epoch` failed: gives the failure that the callers of now read, for its error. A later caller has a new
    /// one. Gives nothing if that round holds the slot no more.
    pub(crate) fn fail(&mut self, epoch: RoundEpoch) -> Option<Failure> {
        self.holds(epoch).then(|| mem::take(&mut self.failure))
    }

    /// Whether the round `epoch` still holds the slot: it did not end, and no one gave it up.
    pub(crate) fn holds(&self, epoch: RoundEpoch) -> bool {
        self.state.is_held() && self.epoch.holds(epoch)
    }

    /// The guard of the round `epoch` lets go: the slot has no round, only if that round still holds it. The slot keeps
    /// the epoch of a round that ended by itself, so that what the round made counts until a later round, or a
    /// take-back. Gives whether it held the slot.
    pub(crate) fn release(&mut self, epoch: RoundEpoch) -> bool {
        let holds = self.holds(epoch);
        if holds {
            self.state = RoundState::Free;
        }
        holds
    }

    /// The task of the round `epoch` is spawned: record it, only if that round still holds a slot that is
    /// claimed. Gives the handle back when it was not recorded, for the caller to cancel.
    pub(crate) fn track(&mut self, epoch: RoundEpoch, abort: Abort) -> Option<Abort> {
        if !self.holds(epoch) {
            return Some(abort);
        }
        match mem::replace(&mut self.state, RoundState::Free).with_task(abort) {
            Ok(recorded) => {
                self.state = recorded;
                None
            }
            Err(abort) => Some(abort),
        }
    }
}

#[cfg(kani)]
mod proofs;
