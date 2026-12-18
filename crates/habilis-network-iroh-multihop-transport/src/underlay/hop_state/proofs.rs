//! Kani proofs of the states of a hop under the gate, with `u8` for the time a wait began.

use crate::underlay::hop_state::HopState;

/// A symbolic state.
fn any_state() -> HopState<u8> {
    let kind: u8 = kani::any();
    kani::assume(kind < 3);
    match kind {
        0 => HopState::Admit,
        1 => HopState::Wait { since: kani::any() },
        _ => HopState::Stuck,
    }
}

/// A step raises the gate generation exactly when the hop changes state (a wait lasts the deadline when its age, `now - since`, reaches `stuck_after`): an admitted hop goes into wait, a
/// wait that lasted the deadline goes into stuck, and nothing else moves; a stuck hop stays stuck.
#[kani::proof]
fn a_not_admitted_step_moves_exactly_when_the_state_changes() {
    let state = any_state();
    let now: u8 = kani::any();
    let stuck_after: u8 = kani::any();

    let step = state.not_admitted(now, |since| now.saturating_sub(since) >= stuck_after);

    let expected_move = match state {
        HopState::Admit => true,
        HopState::Wait { since } => now.saturating_sub(since) >= stuck_after,
        HopState::Stuck => false,
    };
    assert_eq!(
        step.moved, expected_move,
        "a hop moves when it goes into wait or into stuck, and in no other step"
    );
    if let HopState::Admit = state {
        assert!(
            matches!(step.next, HopState::Wait { since } if since == now),
            "a hop that goes into wait begins to wait now"
        );
    }
    if let (HopState::Wait { since: before }, HopState::Wait { since: after }) = (state, step.next)
    {
        assert_eq!(
            before, after,
            "a wait that goes on keeps the time that it began, or it would never reach the deadline"
        );
    }
    if let HopState::Stuck = state {
        assert!(
            matches!(step.next, HopState::Stuck),
            "a stuck hop stays stuck until the gate admits it"
        );
    }
    if !step.moved {
        assert!(
            matches!(
                (state, step.next),
                (HopState::Wait { .. }, HopState::Wait { .. }) | (HopState::Stuck, HopState::Stuck)
            ),
            "a step that does not move keeps the state"
        );
    }
    kani::cover!(
        matches!(state, HopState::Admit) && matches!(step.next, HopState::Wait { .. }),
        "an admitted hop goes into wait"
    );
    kani::cover!(
        matches!(state, HopState::Wait { .. }) && matches!(step.next, HopState::Stuck),
        "a wait that lasted the deadline goes into stuck"
    );
    kani::cover!(
        matches!(state, HopState::Wait { .. }) && !step.moved,
        "a wait that has not lasted the deadline stays"
    );
}

/// An admitted step gives an admitted hop, and moves exactly when the hop was not admitted.
#[kani::proof]
fn an_admitted_step_moves_exactly_from_wait_or_stuck() {
    let state = any_state();

    let step = state.admitted();

    assert!(
        matches!(step.next, HopState::Admit),
        "a hop that the gate admits is admitted"
    );
    let was_off_the_gate = match state {
        HopState::Admit => false,
        HopState::Wait { .. } | HopState::Stuck => true,
    };
    assert_eq!(
        step.moved, was_off_the_gate,
        "a hop that was in wait or stuck is a change of the candidates, and one that was admitted is not"
    );
    kani::cover!(step.moved, "a hop that comes back from wait or stuck");
    kani::cover!(!step.moved, "a hop that stays admitted");
}
