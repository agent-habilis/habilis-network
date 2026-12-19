//! Kani proofs of what is decided about a proof before its signature is checked.

use std::cell::Cell;

use crate::daemon::state::screen::{Binding, Claimant, HeldProof, Screen, ScreenFacts};

/// The lookups of a proof, every one symbolic, and what each says.
struct Lookups {
    pending_run: Option<u64>,
    held: Option<HeldProof>,
    binding: Binding,
}

fn any_lookups() -> Lookups {
    let held: Option<HeldProof> = if kani::any() {
        Some(HeldProof {
            run: kani::any(),
            is_copy: kani::any(),
        })
    } else {
        None
    };
    Lookups {
        pending_run: kani::any(),
        held,
        binding: kani::any(),
    }
}

/// Which lookups the screen made.
struct Asked {
    pending: Cell<bool>,
    held: Cell<bool>,
    binding: Cell<bool>,
}

/// Nothing is checked for a signature unless every lookup lets the proof through: a proof is sent to the
/// signature check only when a sender that is not live has no pending proof of its run or higher, no held
/// proof of the session has its run or higher, and no other member holds the nickname. A refusal never costs
/// a signature. Each lookup is made only when the checks before it let the proof through: the re-announce of a
/// proof that is pending costs the lookup of the pending proof alone, and that of a proof that is held the
/// held proof alone.
#[kani::proof]
fn a_signature_is_checked_only_when_no_lookup_refuses_the_proof() {
    let facts = ScreenFacts {
        claimant: kani::any(),
        proof_run: kani::any(),
    };
    let lookups = any_lookups();
    let asked = Asked {
        pending: Cell::new(false),
        held: Cell::new(false),
        binding: Cell::new(false),
    };

    let verdict = Screen::of(
        facts,
        || {
            asked.pending.set(true);
            lookups.pending_run
        },
        || {
            asked.held.set(true);
            lookups.held
        },
        || {
            asked.binding.set(true);
            lookups.binding
        },
    );

    let quiet = facts.claimant == Claimant::Quiet;
    let pending_copy = quiet
        && lookups
            .pending_run
            .is_some_and(|run| run >= facts.proof_run);
    let held_not_beaten = lookups.held.is_some_and(|held| held.run >= facts.proof_run);
    let runs_let_through = !pending_copy && !held_not_beaten;
    assert_eq!(
        verdict == Screen::CheckSignature,
        runs_let_through && lookups.binding != Binding::OtherMember,
        "a signature is checked exactly when no lookup refuses the proof"
    );
    if pending_copy {
        assert_eq!(
            verdict,
            Screen::Copy,
            "a copy of a pending proof is refused as a copy, never as a tie"
        );
    }
    assert_eq!(
        asked.pending.get(),
        quiet,
        "the pending proof is read only for a sender that is not live"
    );
    assert_eq!(
        asked.held.get(),
        !pending_copy,
        "the held proof is read only when no pending copy refused"
    );
    assert_eq!(
        asked.binding.get(),
        runs_let_through,
        "the binding is read only when the runs let the proof through"
    );
    if verdict == Screen::BoundElsewhere {
        assert!(
            runs_let_through && lookups.binding == Binding::OtherMember,
            "a proof of another member for a held nickname is refused as bound"
        );
    }
    kani::cover!(
        verdict == Screen::CheckSignature,
        "a proof that is checked is reachable"
    );
    kani::cover!(
        verdict == Screen::BoundElsewhere,
        "a bound refusal is reachable"
    );
    kani::cover!(verdict == Screen::Tie, "a tie is reachable");
    kani::cover!(pending_copy, "a pending copy is reachable");
}

/// A held proof refuses by run, and only a run that is not the same proof is counted as a tie: a copy (the same
/// run, member and signature) is not counted, a run that is lower is, and a run that is higher is not refused
/// by the held proof at all.
#[kani::proof]
fn a_held_proof_refuses_a_run_that_is_not_higher_and_counts_all_but_a_copy() {
    let held_run: u64 = kani::any();
    let proof_run: u64 = kani::any();
    let is_copy: bool = kani::any();
    let facts = ScreenFacts {
        claimant: Claimant::Live,
        proof_run,
    };

    let verdict = Screen::of(
        facts,
        || None,
        || {
            Some(HeldProof {
                run: held_run,
                is_copy,
            })
        },
        || Binding::Free,
    );

    if proof_run > held_run {
        assert_eq!(
            verdict,
            Screen::CheckSignature,
            "a higher run is not refused by the held proof"
        );
    } else if proof_run == held_run && is_copy {
        assert_eq!(verdict, Screen::Copy, "a copy is refused and not counted");
    } else {
        assert_eq!(
            verdict,
            Screen::Tie,
            "any other run that is not higher is a counted tie"
        );
    }
    kani::cover!(verdict == Screen::Copy, "a copy is reachable");
    kani::cover!(
        verdict == Screen::Tie && proof_run == held_run,
        "a different proof of one run is reachable"
    );
}
