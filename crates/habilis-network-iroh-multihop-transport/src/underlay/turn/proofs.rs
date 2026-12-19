//! Kani proofs of the turn of a writer, for every state of a hop.

use crate::underlay::hop_state::HopState;
use crate::underlay::turn::Turn;

/// A symbolic state, with `u8` for the time a wait began.
fn any_state() -> HopState<u8> {
    let kind: u8 = kani::any();
    kani::assume(kind < 3);
    match kind {
        0 => HopState::Admit,
        1 => HopState::Wait { since: kani::any() },
        _ => HopState::Stuck,
    }
}

/// Every state has one turn: a cell is written only to a hop that the gate admits, kept only while the hop
/// waits, and dropped only when it is stuck, so none is written and dropped, and none is lost while the hop is
/// in a state that writes or drops. The queue is read exactly when the hop does not wait, which is when no cell
/// is held.
#[kani::proof]
fn a_cell_is_written_only_to_an_admitted_hop_and_the_queue_is_read_only_when_none_is_held() {
    let state = any_state();

    let turn = Turn::of(&state);

    assert_eq!(
        turn == Turn::Write,
        !state.is_off_the_gate(),
        "a cell is written exactly when the gate admits the hop"
    );
    assert_eq!(
        turn == Turn::Wait,
        matches!(state, HopState::Wait { .. }),
        "a cell is kept exactly while the hop waits"
    );
    assert_eq!(
        turn == Turn::Discard,
        matches!(state, HopState::Stuck),
        "a cell is dropped exactly when the hop is stuck"
    );
    assert_eq!(
        turn.reads_queue(),
        !matches!(state, HopState::Wait { .. }),
        "the queue is read exactly when the hop does not wait"
    );
    kani::cover!(turn == Turn::Write, "an admitted hop writes");
    kani::cover!(turn == Turn::Wait, "a waiting hop keeps its cell");
    kani::cover!(turn == Turn::Discard, "a stuck hop drops its cells");
}

/// A hop that loses its path keeps the cells that it has: its first turn after the loss waits, and drops
/// nothing. A hop that waited and gets a path writes the cell that it kept.
#[kani::proof]
fn a_hop_that_loses_its_path_keeps_its_cells_and_one_that_gets_it_back_writes_them() {
    let state = any_state();
    let now: u8 = kani::any();
    let stuck_after: u8 = kani::any();

    let lost = state.not_admitted(now, |since| now.saturating_sub(since) >= stuck_after);
    let regained = state.admitted();

    if matches!(state, HopState::Admit) {
        assert_eq!(
            Turn::of(&lost.next),
            Turn::Wait,
            "the first turn after the loss of the path keeps the cells"
        );
    }
    assert_eq!(
        Turn::of(&regained.next),
        Turn::Write,
        "a hop that the gate admits writes, whatever state it was in"
    );
    kani::cover!(
        matches!(state, HopState::Admit) && Turn::of(&lost.next) == Turn::Wait,
        "an admitted hop loses its path"
    );
    kani::cover!(
        matches!(state, HopState::Wait { .. }) && Turn::of(&lost.next) == Turn::Discard,
        "a wait that lasted the deadline drops its cells"
    );
    kani::cover!(
        matches!(state, HopState::Stuck) && Turn::of(&regained.next) == Turn::Write,
        "a stuck hop is admitted again"
    );
}
