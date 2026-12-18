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

/// What each step leaves, for every entry: a surface shows the key whatever it was; an unsurface clears a shown peer and
/// leaves a held-back return; a hold-back holds a key back that is not shown, and leaves a shown peer shown.
#[kani::proof]
fn each_step_leaves_what_it_names_and_a_shown_peer_is_never_held_back() {
    let entry = any_entry();
    let step = any_move();

    let next = step.on(entry);

    match step {
        Move::Surface => assert_eq!(
            next,
            Some(Shown::Surfaced),
            "a surface leaves the key shown"
        ),
        Move::Unsurface => match entry {
            Some(Shown::Surfaced) => {
                assert_eq!(next, None, "a peer that leaves is no longer shown")
            }
            _ => assert_eq!(
                next, entry,
                "an unsurface leaves a held-back return and an unknown key"
            ),
        },
        Move::HoldBack => match entry {
            Some(Shown::Surfaced) => {
                assert_eq!(
                    next, entry,
                    "a shown peer stays shown when a return is held back"
                );
            }
            _ => assert_eq!(
                next,
                Some(Shown::HeldBack),
                "a key that is not shown is held back"
            ),
        },
    }
    kani::cover!(
        step == Move::Surface && entry == Some(Shown::HeldBack),
        "a held-back return that is shown"
    );
    kani::cover!(
        step == Move::Unsurface && entry == Some(Shown::Surfaced),
        "a shown peer that leaves"
    );
    kani::cover!(
        step == Move::HoldBack && entry == Some(Shown::Surfaced),
        "a hold-back of a shown peer"
    );
}
