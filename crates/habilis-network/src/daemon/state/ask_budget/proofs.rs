//! Kani proofs of the budget of the proof requests, on small caps and a count of seconds.

use std::time::Duration;

use crate::daemon::state::ask_budget::{AskBudget, Caps};
use crate::util::moment::Moment;
use crate::util::table::Table;
use crate::util::table::vec_table::VecTable;

/// A second on a clock that starts at zero, so a proof needs no `Instant`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Second(u8);

impl Moment for Second {
    fn since(self, earlier: Self) -> Duration {
        Duration::from_secs(u64::from(self.0.saturating_sub(earlier.0)))
    }
}

/// The caps of a proof: small, and a window of 10 seconds.
const CAPS: Caps = Caps {
    per_endpoint: 2,
    in_all: 2,
    first_in_all: 2,
    first_bound: 2,
    per_nickname: 1,
    endpoints_max: 2,
    reserve_endpoints_max: 2,
    window: Duration::from_secs(10),
};

type Budget = AskBudget<u8, u8, Second, VecTable<u8, (Second, usize)>, VecTable<u8, usize>>;

/// The asks that the reserve gave for `name`.
fn share_of(shares: &VecTable<u8, usize>, name: u8) -> usize {
    shares.get(&name).copied().unwrap_or(0)
}

/// An endpoint of a proof: one of three.
fn any_peer() -> u8 {
    kani::any_where(|peer: &u8| *peer < 3)
}

/// A point inside the first window of the budget.
fn any_second_in_the_window() -> Second {
    Second(kani::any_where(|second: &u8| *second < 10))
}

/// Inside one window, with no claim of a bound nickname: no endpoint gets more than its cap, and the asks
/// that go in all are at most the first asks and the asks after them. A full table of live counts refuses an
/// endpoint that it does not track, and never drops a live count to make room.
#[kani::proof]
#[kani::unwind(5)]
fn asks_in_one_window_stay_under_the_cap_of_an_endpoint_and_the_caps_in_all() {
    let mut budget = Budget::new(CAPS);
    let mut allowed_of = [0_usize; 3];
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

/// Inside one window, the reserve of the bound nicknames: each ask takes at most one place of the reserve, so
/// the reserve never gives more than its total, and a nickname never more than its share. The reserve is read
/// before and after each ask: it moves by one place or by none, and never below what it gave.
#[kani::proof]
#[kani::unwind(6)]
fn the_reserve_of_a_window_gives_each_place_once_and_never_more_than_its_total() {
    let mut budget = Budget::new(CAPS);
    let mut allowed_of = [0_usize; 3];

    for _ in 0..3 {
        let peer = any_peer();
        let name: u8 = kani::any_where(|name: &u8| *name < 2);
        let claims: bool = kani::any();
        let total_before = budget.bound.as_ref().map_or(0, |reserve| reserve.total);

        let went = budget.ask(&peer, claims.then_some(&name), any_second_in_the_window());

        let total_after = budget.bound.as_ref().map_or(0, |reserve| reserve.total);
        assert!(
            total_after == total_before || total_after == total_before + 1,
            "an ask takes one place of the reserve or none, never two and never gives one back"
        );
        if !claims {
            assert_eq!(total_after, total_before, "an ask with no claim takes none");
        }
        if total_after == total_before + 1 {
            assert!(
                went,
                "a place of the reserve is taken only by an ask that goes"
            );
        }
        assert!(
            total_after <= CAPS.first_bound,
            "the reserve gives at most its total in a window"
        );
        if let Some(reserve) = &budget.bound {
            let shares: [usize; 2] = [
                share_of(&reserve.by_nickname, 0),
                share_of(&reserve.by_nickname, 1),
            ];
            assert!(
                shares[0] <= CAPS.per_nickname && shares[1] <= CAPS.per_nickname,
                "a nickname gets its share and no more"
            );
            assert_eq!(
                shares[0] + shares[1],
                reserve.total,
                "the shares of the nicknames are the places that were taken"
            );
        }
        if went {
            allowed_of[usize::from(peer)] += 1;
        }
        assert!(
            allowed_of[usize::from(peer)] <= CAPS.per_endpoint,
            "the reserve does not give an endpoint more than its cap"
        );
    }
    let given = budget.bound.as_ref().map_or(0, |reserve| reserve.total);
    kani::cover!(given == CAPS.first_bound, "the reserve is used up");
    kani::cover!(given == 1, "one place taken is reachable");
}

/// A new window forgets exactly what it should. A reserve that started at the time of its first ask, and an ask
/// that comes after its window has passed: the reserve starts again (its total is the one ask, only its own
/// nickname has a share), the count in all starts again, and an endpoint keeps its count in the reserve exactly
/// when its own first ask is still inside its own window.
#[kani::proof]
#[kani::unwind(6)]
fn a_new_window_forgets_the_places_and_keeps_exactly_the_endpoints_inside_their_own_window() {
    let mut budget = Budget::new(CAPS);
    let first_at = Second(kani::any_where(|second: &u8| *second < 10));
    let second_at = Second(kani::any_where(|second: &u8| {
        *second >= first_at.0 && *second < 10
    }));
    let later = Second(kani::any_where(|second: &u8| {
        *second >= first_at.0 + 10 && *second < 40
    }));

    assert!(budget.ask(&0, Some(&0), first_at), "the first ask goes");
    assert!(budget.ask(&1, Some(&1), second_at), "the second ask goes");
    let went = budget.ask(&2, Some(&0), later);

    let reserve = budget.bound.as_ref().expect("the reserve is there");
    assert!(
        went,
        "an ask in a new window goes: the old places are forgotten"
    );
    assert_eq!(
        reserve.start, later,
        "the reserve starts at its first ask of the window"
    );
    assert_eq!(
        reserve.total, 1,
        "only the ask of the new window is in the total"
    );
    assert_eq!(
        reserve.by_nickname.get(&0).copied(),
        Some(1),
        "the share of the nickname starts again"
    );
    assert!(
        reserve.by_nickname.get(&1).is_none(),
        "a nickname that did not ask in the window has no share"
    );
    let first_kept = reserve.by_endpoint.get(&0).is_some();
    let second_kept = reserve.by_endpoint.get(&1).is_some();
    assert_eq!(
        first_kept,
        later.since(first_at) < CAPS.window,
        "an endpoint is kept exactly while its own first ask is inside its window"
    );
    assert_eq!(
        second_kept,
        later.since(second_at) < CAPS.window,
        "the same for the other endpoint"
    );
    let all = budget.all.expect("the count in all is there");
    assert_eq!(
        all.start, later,
        "the count in all starts again at the first ask of the window"
    );
    kani::cover!(!first_kept, "an endpoint forgotten is reachable");
    kani::cover!(second_kept, "an endpoint kept is reachable");
}
