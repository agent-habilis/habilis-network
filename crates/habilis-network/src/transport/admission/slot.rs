//! One slot of the admission table.

use iroh::endpoint::WeakConnectionHandle;
use n0_future::task::AbortHandle;

use super::{Round, RoundEpoch};

/// Everything held under one peer. `Abort` is the handle that cancels the task of a round, and `Conn` is the weak
/// handle of a connection; each is a parameter so that a proof can build a slot without the handles of the network.
#[derive(Debug, Clone)]
pub(crate) struct Slot<Abort = AbortHandle, Conn = WeakConnectionHandle> {
    /// The signalling round that holds the negotiation slot.
    pub(crate) round: Option<Round<Abort>>,
    /// Every QUIC connection to the peer, whatever its protocol or path.
    pub(crate) conns: Vec<Conn>,
    /// Which round holds the slot: a guard releases the slot only if its round still does.
    pub(crate) epoch: RoundEpoch,
    /// The round that holds the slot is an offer of this node, not an answer.
    pub(crate) outgoing: bool,
}

impl<Abort, Conn> Slot<Abort, Conn> {
    pub(crate) fn new() -> Self {
        Self {
            round: None,
            conns: Vec::new(),
            epoch: RoundEpoch::FIRST,
            outgoing: false,
        }
    }

    /// A round takes the slot: it is admitted, and its epoch is the one that its guard names.
    pub(crate) fn begin(&mut self, outgoing: bool) -> RoundEpoch {
        self.round = Some(Round::Admitted);
        self.epoch = self.epoch.next();
        self.outgoing = outgoing;
        self.epoch
    }

    /// The round is given up: the slot has no round, and the next epoch, so that the guard of the round that
    /// went holds nothing. Gives the handle of its task if it was running, for the caller to cancel.
    pub(crate) fn end_round(&mut self) -> Option<Abort> {
        let running = match self.round.take() {
            Some(Round::Running(abort)) => Some(abort),
            Some(Round::Admitted) | None => None,
        };
        self.epoch = self.epoch.next();
        self.outgoing = false;
        running
    }

    /// The guard of the round `epoch` lets go: the slot has no round, only if that round still holds it. Gives
    /// whether it did.
    pub(crate) fn release(&mut self, epoch: RoundEpoch) -> bool {
        let holds = self.epoch.holds(epoch);
        if holds {
            self.round = None;
        }
        holds
    }

    /// The task of the round `epoch` is spawned: record it, only if that round still holds a slot that is
    /// claimed. Gives the handle back when it was not recorded, for the caller to cancel.
    pub(crate) fn track(&mut self, epoch: RoundEpoch, abort: Abort) -> Option<Abort> {
        match self.round.as_mut() {
            Some(round) if self.epoch.holds(epoch) => {
                *round = Round::Running(abort);
                None
            }
            Some(_) | None => Some(abort),
        }
    }
}

#[cfg(kani)]
mod proofs;
