//! The part of the decision on a proof that comes after its signature is checked.

use super::screen::Claimant;

/// What is known of a valid proof when it is placed.
#[derive(Debug, Clone, Copy)]
pub(super) struct PlacementFacts {
    /// Whether the sender is live.
    pub(super) claimant: Claimant,
    /// The member of the proof holds the nickname already. A proof of another member for a held nickname never
    /// gets here: the screen refused it.
    pub(super) member_holds_name: bool,
    /// The run of the proof.
    pub(super) proof_run: u64,
    /// The highest run, among the other sessions of the member of the proof, of one that is live: none if none is.
    pub(super) live_rival_run: Option<u64>,
}

/// Where a valid proof goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Placement {
    /// The sender is not live: keep the proof inactive. `restart` says that it is a restart of the member that holds
    /// the nickname (a higher run than any in the book).
    Pending {
        /// A restart of the member that holds the nickname.
        restart: bool,
    },
    /// A live session of the member has a run that is not lower: refused, counted as a tie.
    RefuseTie,
    /// The proof is held, and the sessions of the member with older runs go.
    Hold,
}

impl Placement {
    /// The place of a valid proof. A sender that is not live never replaces or evicts a session. A run that is not
    /// higher than the run of a live session of the member never replaces it: a session that is not in the roster is
    /// dead and never blocks, whatever its run. `highest_run` (the highest run of the member of the proof in the book) is
    /// read only for a sender that is not live, the one that needs it.
    pub(super) fn of(facts: PlacementFacts, highest_run: impl FnOnce() -> u64) -> Self {
        if facts.claimant == Claimant::Quiet {
            // the member that holds the nickname is the member of this proof, or none
            let restart = facts.member_holds_name && facts.proof_run > highest_run();
            return Self::Pending { restart };
        }
        if facts
            .live_rival_run
            .is_some_and(|run| run >= facts.proof_run)
        {
            return Self::RefuseTie;
        }
        Self::Hold
    }
}

#[cfg(kani)]
mod proofs;
