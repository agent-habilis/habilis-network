//! One slot of the admission table.

use iroh::endpoint::WeakConnectionHandle;
use std::mem;

use n0_future::task::AbortHandle;

use super::{PaceStep, Round, RoundEpoch, RoundState, Side};

/// Everything held under one peer. `Abort` is the handle that cancels the task of a round, and `Conn` is the weak
/// handle of a connection; each is a parameter so that a proof can build a slot without the handles of the network.
#[derive(Debug, Clone)]
pub(crate) struct Slot<Abort = AbortHandle, Conn = WeakConnectionHandle> {
    /// The signalling round that holds the negotiation slot, and the role of this node in it.
    pub(crate) state: RoundState<Abort>,
    /// Every QUIC connection to the peer, whatever its protocol or path.
    pub(crate) conns: Vec<Conn>,
    /// Which round holds the slot: a guard releases the slot only if its round still does.
    pub(crate) epoch: RoundEpoch,
    /// The epoch of the last round that was admitted to this slot.
    pub(crate) admitted: RoundEpoch,
    /// What the last round that was admitted changed in the pace of the offers.
    pub(crate) pace_step: PaceStep,
}

/// What an offer of the peer did to the slot.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Preempted<Abort> {
    /// No offer of this node held the slot: nothing changed.
    Kept,
    /// The offer of this node was given up, and the handle of its task if it ran.
    GivenUp(Option<Abort>),
}

impl<Abort, Conn> Slot<Abort, Conn> {
    #[cfg(kani)]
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
            pace_step: PaceStep::NoStep,
        }
    }

    /// A round takes the slot: it is admitted, and its epoch is the one that its guard names.
    pub(crate) fn begin(&mut self, side: Side) -> RoundEpoch {
        self.state = RoundState::admitted(side);
        self.epoch = self.epoch.next();
        self.admitted = self.epoch;
        self.pace_step = PaceStep::NoStep;
        self.epoch
    }

    /// The round is given up: the slot has no round, and the next epoch, so that the guard of the round that
    /// went holds nothing. Gives the handle of its task if it was running, for the caller to cancel.
    pub(crate) fn end_round(&mut self) -> Option<Abort> {
        let running = match mem::replace(&mut self.state, RoundState::Free) {
            RoundState::Held {
                round: Round::Running(abort),
                ..
            } => Some(abort),
            RoundState::Held {
                round: Round::Admitted,
                ..
            }
            | RoundState::Free => None,
        };
        self.epoch = self.epoch.next();
        running
    }

    /// The peer offers while an offer of this node holds the slot: the offer is given up, so that the
    /// offer of the peer is answered. Changes nothing when no such offer holds the slot (an answer and a
    /// firm offer are never given up); otherwise it gives the handle of the task of the offer if it ran, for the caller to
    /// cancel.
    pub(crate) fn preempt_offer(&mut self) -> Preempted<Abort> {
        if self.state.is_offering() {
            Preempted::GivenUp(self.end_round())
        } else {
            Preempted::Kept
        }
    }

    /// The guard of the round `epoch` lets go: the slot has no round, only if that round still holds it. Gives
    /// whether it did.
    pub(crate) fn release(&mut self, epoch: RoundEpoch) -> bool {
        let holds = self.epoch.holds(epoch);
        if holds {
            self.state = RoundState::Free;
        }
        holds
    }

    /// The task of the round `epoch` is spawned: record it, only if that round still holds a slot that is
    /// claimed. Gives the handle back when it was not recorded, for the caller to cancel.
    pub(crate) fn track(&mut self, epoch: RoundEpoch, abort: Abort) -> Option<Abort> {
        if !self.epoch.holds(epoch) {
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
