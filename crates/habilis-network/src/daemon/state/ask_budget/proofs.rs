//! Kani proofs of the budget of the proof requests, on small caps and a count of seconds.

use crate::daemon::state::ask_budget::second::Second;
use crate::daemon::state::ask_budget::{SMALL_CAPS as CAPS, SmallBudget as Budget};

/// An endpoint of a proof: one of two.
fn any_peer() -> u8 {
    kani::any_where(|peer: &u8| *peer < 2)
}

/// A point inside the first window of the budget.
fn any_second_in_the_window() -> Second {
    Second(kani::any_where(|second: &u8| *second < 2))
}

/// Inside one window, with no claim of a bound nickname: no endpoint gets more than its cap, and the asks
/// that go in all are at most the first asks and the asks after them. A full table of live counts refuses an
/// endpoint that it does not track, and never drops a live count to make room.
#[kani::proof]
#[kani::unwind(5)]
fn asks_in_one_window_stay_under_the_cap_of_an_endpoint_and_the_caps_in_all() {
    let mut budget = Budget::new(CAPS);
    let mut allowed_of = [0_usize; 2];
    let mut firsts = 0;
    let mut afters = 0;

    for _ in 0..4 {
        let peer = any_peer();
        let before = budget.endpoints();
        let counted_before = allowed_of[usize::from(peer)];

        let went = budget.ask(&peer, None, any_second_in_the_window());

        if went && counted_before > 0 {
            assert!(
                firsts + afters < CAPS.in_all,
                "an ask after the first goes only while the asks of the window are under the cap in all"
            );
        }
        if went {
            allowed_of[usize::from(peer)] += 1;
            if counted_before == 0 {
                firsts += 1;
            } else {
                afters += 1;
            }
        }
        assert!(
            allowed_of[usize::from(peer)] <= CAPS.per_endpoint,
            "an endpoint gets its cap of asks and no more in a window"
        );
        assert!(
            budget.endpoints() >= before,
            "a count inside its window is never dropped to make room"
        );
        assert!(
            budget.endpoints() <= CAPS.endpoints_max,
            "the table of counts holds its cap"
        );
        if went && counted_before == 0 {
            assert!(budget.endpoints() > 0, "a first ask is counted");
        }
    }

    assert!(
        firsts <= CAPS.first_in_all,
        "a window holds the first asks of its cap and no more"
    );
    assert!(
        afters <= CAPS.in_all,
        "a window holds the asks after the first of its cap and no more"
    );
    kani::cover!(afters > 0, "an ask after the first is reachable");
    kani::cover!(firsts == CAPS.first_in_all, "the first asks are used up");
    kani::cover!(
        allowed_of[0] == CAPS.per_endpoint,
        "an endpoint uses its cap"
    );
}
