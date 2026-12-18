//! Every small case of the reserve and of the new window of the ask budget, walked one by one. The two cases were Kani
//! harnesses that took minutes: the domains are small enough to enumerate, with the assertions of the harnesses.

use std::collections::HashMap;

use crate::daemon::state::ask_budget::second::Second;
use crate::daemon::state::ask_budget::{SMALL_CAPS as CAPS, SmallBudget as Budget};
use crate::util::moment::Moment;

/// One ask of the reserve case: an endpoint, a nickname, whether the ask claims it, and a second in the first window.
#[derive(Debug, Clone, Copy)]
struct Step {
    peer: u8,
    name: u8,
    claims: bool,
    second: u8,
}

/// Every step of the domain: two endpoints, two nicknames, a claim or none, two seconds.
fn every_step() -> Vec<Step> {
    let mut steps = Vec::new();
    for peer in 0..2 {
        for name in 0..2 {
            for claims in [false, true] {
                for second in 0..2 {
                    steps.push(Step {
                        peer,
                        name,
                        claims,
                        second,
                    });
                }
            }
        }
    }
    steps
}

/// The asks that the reserve gave for `name`.
fn share_of(shares: &HashMap<u8, usize>, name: u8) -> usize {
    shares.get(&name).copied().unwrap_or(0)
}

/// The places that the reserve has taken.
fn given(budget: &Budget) -> usize {
    budget.bound.as_ref().map_or(0, |reserve| reserve.total)
}

/// Inside one window, the reserve of the bound nicknames: each ask takes at most one place of the reserve, so the reserve
/// never gives more than its total, and a nickname never more than its share.
#[test]
fn the_reserve_of_a_window_gives_each_place_once_and_never_more_than_its_total() {
    let _guard = ::habilis_network_test_tracing::init();
    let steps = every_step();
    let mut covered_full = false;
    let mut covered_one = false;

    for first in &steps {
        for second in &steps {
            for third in &steps {
                let mut budget = Budget::new(CAPS);
                let mut allowed_of = [0_usize; 2];
                for step in [first, second, third] {
                    let before = given(&budget);

                    let went = budget.ask(
                        &step.peer,
                        step.claims.then_some(&step.name),
                        Second(step.second),
                    );

                    let after = given(&budget);
                    assert!(
                        after == before || after == before + 1,
                        "an ask takes one place of the reserve or none, never two and never gives one back: {step:?}"
                    );
                    if !step.claims {
                        assert_eq!(after, before, "an ask with no claim takes none");
                    }
                    if after == before + 1 {
                        assert!(
                            went,
                            "a place of the reserve is taken only by an ask that goes"
                        );
                    }
                    assert!(
                        after <= CAPS.first_bound,
                        "the reserve gives at most its total in a window"
                    );
                    if let Some(reserve) = &budget.bound {
                        let shares = [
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
                        allowed_of[usize::from(step.peer)] += 1;
                    }
                    assert!(
                        allowed_of[usize::from(step.peer)] <= CAPS.per_endpoint,
                        "the reserve does not give an endpoint more than its cap"
                    );
                }
                covered_full |= given(&budget) == CAPS.first_bound;
                covered_one |= given(&budget) == 1;
            }
        }
    }
    assert!(
        covered_full,
        "a case in which the reserve is used up exists"
    );
    assert!(covered_one, "a case in which one place is taken exists");
}

/// A new window forgets exactly what it should. A reserve that started at the time of its first ask, and an ask that comes
/// after its window has passed: the reserve starts again, the count in all starts again, and an endpoint keeps its count in the
/// reserve exactly when its own first ask is still inside its own window.
#[test]
fn a_new_window_forgets_the_places_and_keeps_exactly_the_endpoints_inside_their_own_window() {
    let _guard = ::habilis_network_test_tracing::init();
    let mut forgot_first = false;
    let mut kept_second = false;

    for first_at in 0..2_u8 {
        for second_at in first_at..2 {
            for later in (first_at + 3)..6 {
                let (first_at, second_at, later) =
                    (Second(first_at), Second(second_at), Second(later));
                let mut budget = Budget::new(CAPS);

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
                    !reserve.by_nickname.contains_key(&1),
                    "a nickname that did not ask in the window has no share"
                );
                let first_kept = reserve.by_endpoint.contains_key(&0);
                let second_kept = reserve.by_endpoint.contains_key(&1);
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
                forgot_first |= !first_kept;
                kept_second |= second_kept;
            }
        }
    }
    assert!(
        forgot_first,
        "a case in which an endpoint is forgotten exists"
    );
    assert!(kept_second, "a case in which an endpoint is kept exists");
}
