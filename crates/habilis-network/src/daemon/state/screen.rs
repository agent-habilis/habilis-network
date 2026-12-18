//! The part of the decision on a proof that comes before its signature is checked.

/// Whether the sender of a frame is in the roster, live, after the frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(super) enum Claimant {
    /// The sender is live.
    Live,
    /// The sender is not live: an old copy of a frame, or a quiet session.
    Quiet,
}

/// Who holds the nickname that a proof claims, as the roster binds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(kani, derive(kani::Arbitrary))]
pub(super) enum Binding {
    /// No held session binds the nickname.
    Free,
    /// The member of the proof holds the nickname.
    OwnMember,
    /// Another member holds the nickname.
    OtherMember,
}

/// The proof that is held for the session of a frame, if any.
#[derive(Debug, Clone, Copy)]
pub(super) struct HeldProof {
    /// Its run.
    pub(super) run: u64,
    /// The proof of the frame is the same proof: the same run, member and signature.
    pub(super) is_copy: bool,
}

/// What is known of a proof from lookups alone, before its signature is checked.
#[derive(Debug, Clone, Copy)]
pub(super) struct ScreenFacts {
    /// Whether the sender is live.
    pub(super) claimant: Claimant,
    /// The run of the proof that the session has pending, if any.
    pub(super) pending_run: Option<u64>,
    /// The proof that the session holds, if any.
    pub(super) held: Option<HeldProof>,
    /// The run of the proof of the frame.
    pub(super) proof_run: u64,
}

/// What to do with a proof before checking its signature. No refusal costs a signature: a copy of a proof
/// that came with a resent frame, and a replay of a refused one, cost a lookup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Screen {
    /// Refused: a copy of a proof that is held or pending. Not counted.
    Copy,
    /// Refused: its run does not beat the run that is held. Counted as a tie.
    Tie,
    /// Refused: another member holds the nickname. Counted.
    BoundElsewhere,
    /// Nothing refuses it yet: check the signature.
    CheckSignature,
}

impl Screen {
    /// The verdict for `facts`. `binding` is asked only when the runs let the proof through, because it
    /// scans the book.
    pub(super) fn of(facts: ScreenFacts, binding: impl FnOnce() -> Binding) -> Self {
        // A copy of the pending proof of a sender that is still not live costs a lookup, as a copy of a held one.
        if facts.claimant == Claimant::Quiet
            && facts.pending_run.is_some_and(|run| run >= facts.proof_run)
        {
            return Self::Copy;
        }
        // The run is compared first: a copy of the held proof, which comes with each resent or re-announced
        // `joined` frame, costs no signature check.
        if let Some(held) = facts.held
            && held.run >= facts.proof_run
        {
            let copy = held.run == facts.proof_run && held.is_copy;
            return if copy { Self::Copy } else { Self::Tie };
        }
        // The binding is checked before the signature: a copy of a refused proof costs a lookup.
        if binding() == Binding::OtherMember {
            return Self::BoundElsewhere;
        }
        Self::CheckSignature
    }
}

#[cfg(kani)]
mod proofs;
