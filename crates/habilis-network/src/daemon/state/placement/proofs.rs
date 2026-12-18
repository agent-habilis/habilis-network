//! Kani proofs of where a valid proof goes.

use std::cell::Cell;

use crate::daemon::state::placement::{Placement, PlacementFacts};
use crate::daemon::state::screen::{Binding, Claimant};

/// A sender that is not live never replaces or evicts a session: its proof is kept pending, whatever its run and
/// whatever the live sessions of its member hold. It is a restart exactly when the nickname is held by the member
/// and the run is higher than any in the book. The highest run is read only for such a sender.
#[kani::proof]
fn a_sender_that_is_not_live_only_pends_its_proof() {
    let binding: Binding = kani::any();
    kani::assume(binding != Binding::OtherMember);
    let proof_run: u64 = kani::any();
    let highest: u64 = kani::any();
    let asked = Cell::new(false);
    let facts = PlacementFacts {
        claimant: Claimant::Quiet,
        binding,
        proof_run,
        live_rival_run: kani::any(),
    };

    let placement = Placement::of(facts, || {
        asked.set(true);
        highest
    });

    assert_eq!(
        placement,
        Placement::Pending {
            restart: binding == Binding::OwnMember && proof_run > highest
        },
        "a proof of a sender that is not live is pending, and a restart only above every run"
    );
    kani::cover!(
        matches!(placement, Placement::Pending { restart: true }),
        "a restart is reachable"
    );
    kani::cover!(
        matches!(placement, Placement::Pending { restart: false }),
        "a pending proof that is no restart is reachable"
    );
}

/// A live sender's proof replaces the older sessions of its member only when its run is higher than every live
/// session of that member: a run that is not higher than the run of a live session is refused, a session that
/// is not in the roster never blocks, and the highest run is never read for a live sender.
#[kani::proof]
fn a_run_that_is_not_higher_than_a_live_session_never_replaces_it() {
    let proof_run: u64 = kani::any();
    let live_rival_run: Option<u64> = kani::any();
    let asked = Cell::new(false);
    let facts = PlacementFacts {
        claimant: Claimant::Live,
        binding: kani::any(),
        proof_run,
        live_rival_run,
    };

    let placement = Placement::of(facts, || {
        asked.set(true);
        0
    });

    assert!(
        !asked.get(),
        "the highest run is for a sender that is not live"
    );
    match placement {
        Placement::Hold => assert!(
            live_rival_run.is_none_or(|run| run < proof_run),
            "a proof is held only above every live session of its member"
        ),
        Placement::RefuseTie => assert!(
            live_rival_run.is_some_and(|run| run >= proof_run),
            "a tie is refused only against a live session that is not lower"
        ),
        Placement::Pending { .. } => panic!("a live sender is never pending"),
    }
    kani::cover!(placement == Placement::Hold, "a held proof is reachable");
    kani::cover!(
        placement == Placement::RefuseTie,
        "a refused tie is reachable"
    );
}
