//! Kani proofs of what a frame shows of its sender, for every combination of its facts.

use crate::lifecycle::surfacing::{Entry, Silence, Standing, SurfaceInput, Surfacing};

/// A symbolic set of facts.
fn any_input() -> SurfaceInput {
    let entry_pick: u8 = kani::any();
    let entry = match entry_pick % 3 {
        0 => Entry::Returned,
        1 => Entry::Stale,
        _ => Entry::Steady,
    };
    let standing_pick: u8 = kani::any();
    let standing = match standing_pick % 4 {
        0 => Standing::NotInRoster,
        1 => Standing::New,
        2 => Standing::HeldBack,
        _ => Standing::Surfaced,
    };
    SurfaceInput {
        entry,
        shown: kani::any(),
        proves: kani::any(),
        standing,
    }
}

/// A peer is shown as arrived only when it is in the roster and was never shown, and a peer whose return was held back
/// is never shown as arrived: it reads as returned, whatever frame shows it. A peer that was shown is never shown
/// as arrived again, and a stale frame shows nothing.
#[kani::proof]
fn an_arrival_needs_a_new_peer_and_a_held_back_return_reads_as_a_return() {
    let input = any_input();

    let step = Surfacing::of(input);

    if step == Surfacing::Arrive {
        assert_eq!(
            input.standing,
            Standing::New,
            "only a peer in the roster that was never shown arrives"
        );
        assert!(
            input.shown && input.proves && input.entry == Entry::Steady,
            "an arrival needs a shown peer, a frame that proves presence and a steady entry"
        );
    }
    if input.entry == Entry::Steady
        && input.shown
        && input.proves
        && input.standing == Standing::HeldBack
    {
        assert_eq!(
            step,
            Surfacing::Return,
            "a peer whose return was held back reads as returned when a frame shows it"
        );
    }
    if input.entry == Entry::Returned {
        assert_eq!(
            step,
            if input.shown {
                Surfacing::Return
            } else {
                Surfacing::HoldBack
            },
            "a return is shown when the peer is shown, and held back when it is not"
        );
    }
    if input.entry == Entry::Stale {
        assert_eq!(step, Surfacing::Nothing, "a stale frame shows nothing");
    }
    if input.standing == Standing::Surfaced && input.entry != Entry::Returned {
        assert_eq!(
            step,
            Surfacing::Nothing,
            "a peer that was shown is not shown again"
        );
    }
    kani::cover!(step == Surfacing::Arrive, "an arrival");
    kani::cover!(
        step == Surfacing::Return && input.entry == Entry::Steady,
        "a held back return shown by a steady frame"
    );
    kani::cover!(step == Surfacing::HoldBack, "a return that waits");
    kani::cover!(
        step == Surfacing::Nothing && input.standing == Standing::NotInRoster,
        "a peer that is not in the roster shows nothing"
    );
}

/// The silence sweep times a peer out exactly when its arrival or return was shown: a peer that was never shown
/// (a ghost, or one whose return was held back) leaves silently, and a key that is not in the roster is left alone.
#[kani::proof]
fn a_silent_peer_times_out_exactly_when_it_was_shown() {
    let standing = any_input().standing;

    let silence = Silence::of(standing);

    assert_eq!(
        silence == Silence::Timeout,
        standing == Standing::Surfaced,
        "the operator reads a timeout exactly for a peer that was shown"
    );
    assert_eq!(
        silence == Silence::Absent,
        standing == Standing::NotInRoster,
        "only a key outside the roster is left alone"
    );
    kani::cover!(silence == Silence::Timeout, "a shown peer times out");
    kani::cover!(
        silence == Silence::Ghost && standing == Standing::HeldBack,
        "a held-back return leaves silently"
    );
    kani::cover!(
        silence == Silence::Ghost && standing == Standing::New,
        "a ghost leaves silently"
    );
    kani::cover!(
        silence == Silence::Absent,
        "a key that is not in the roster"
    );
}
