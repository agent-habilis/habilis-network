//! Kani proofs of what a step does to what the operator was shown of a key, for every entry and every step.

use crate::daemon::state::exposure::{Move, Shown};

/// A symbolic entry.
fn any_entry() -> Option<Shown> {
    let pick: u8 = kani::any();
    match pick % 3 {
        0 => None,
        1 => Some(Shown::Surfaced),
        _ => Some(Shown::HeldBack),
    }
}

/// A symbolic step.
fn any_move() -> Move {
    let pick: u8 = kani::any();
    match pick % 3 {
        0 => Move::Surface,
        1 => Move::Unsurface,
        _ => Move::HoldBack,
    }
}

/// Each step reports exactly what it names: a surface leaves the key shown and reports a key that was not
/// shown, a hold-back holds the return back, and an unsurface takes only a shown peer and leaves a held-back
/// return.
#[kani::proof]
fn each_step_reports_what_it_names_and_an_unsurface_leaves_a_held_back_return() {
    let entry = any_entry();
    let step = any_move();

    let (next, done) = step.on(entry);

    match step {
        Move::Surface => {
            assert_eq!(
                next,
                Some(Shown::Surfaced),
                "a surface leaves the key shown"
            );
            assert_eq!(
                done,
                entry != Some(Shown::Surfaced),
                "a surface reports a key that was not shown"
            );
        }
        Move::HoldBack => assert_eq!(
            next,
            Some(Shown::HeldBack),
            "a hold-back holds the return back"
        ),
        Move::Unsurface => {
            assert_eq!(
                done,
                entry == Some(Shown::Surfaced),
                "an unsurface reports exactly a shown key"
            );
            if entry == Some(Shown::HeldBack) {
                assert_eq!(next, entry, "an unsurface leaves a held-back return");
            }
            if entry == Some(Shown::Surfaced) {
                assert_eq!(next, None, "a peer that leaves is no longer shown");
            }
        }
    }
    kani::cover!(
        step == Move::Surface && entry == Some(Shown::HeldBack) && done,
        "a held-back return that is shown"
    );
    kani::cover!(step == Move::Unsurface && done, "a shown peer that leaves");
    kani::cover!(
        step == Move::Unsurface && entry == Some(Shown::HeldBack) && !done,
        "an unsurface that finds only a held-back return"
    );
}
