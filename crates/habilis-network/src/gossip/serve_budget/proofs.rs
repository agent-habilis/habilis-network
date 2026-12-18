//! Kani proofs of the serve budget, on `u8` slots, a `u8` clock and a table on an array.

use crate::gossip::serve_budget::{ServeBudget, ServeLimits};
use crate::util::table::Table;
use crate::util::table::vec_table::VecTable;

/// The length of a window in the proofs' clock.
const WINDOW: u8 = 2;

type Budget = ServeBudget<u8, u8, VecTable<u8, usize>>;

/// The answers of the table, summed.
fn counted(budget: &Budget) -> usize {
    let mut total = 0;
    for slot in 0..2_u8 {
        total += budget.per_endpoint.get(&slot).copied().unwrap_or(0);
    }
    total
}

/// A symbolic budget that keeps its invariant: the answers of each slot, and in all the sum of them.
fn any_budget() -> Budget {
    let mut budget = Budget::default();
    let started: bool = kani::any();
    if started {
        let start: u8 = kani::any();
        kani::assume(start < 4);
        budget.window_start = Some(start);
        let mut total = 0;
        for slot in 0..2_u8 {
            let spent: usize = kani::any();
            kani::assume(spent <= 2);
            if spent > 0 {
                budget.per_endpoint.insert(slot, spent);
                total += spent;
            }
        }
        budget.global = total;
    }
    budget
}

/// From any budget that keeps its invariant, one admission keeps it: the answers in all are the sum of those of the
/// slots, no slot has more than its limit, and the answers in all are no more than their limit. A new window starts
/// with nothing.
#[kani::proof]
#[kani::unwind(6)]
fn one_admission_keeps_the_answers_in_all_equal_to_the_sum_and_within_the_limits() {
    let mut budget = any_budget();
    let limits = ServeLimits {
        per_slot: 2,
        in_all: 3,
    };
    let slot: u8 = kani::any();
    kani::assume(slot < 2);
    let now: u8 = kani::any();
    kani::assume(now < 8);
    let before = counted(&budget);
    kani::assume(budget.global <= limits.in_all);

    let admitted = budget.admit_with(slot, now, limits, |start| {
        now.saturating_sub(start) >= WINDOW
    });

    assert_eq!(
        counted(&budget),
        budget.global,
        "the answers in all are the sum of the answers of the slots"
    );
    assert!(
        budget.global <= limits.in_all,
        "no more answers in all than the limit"
    );
    for each in 0..2_u8 {
        assert!(
            budget.per_endpoint.get(&each).copied().unwrap_or(0) <= limits.per_slot,
            "no slot has more answers than its limit"
        );
    }
    if !admitted {
        let spent = budget.per_endpoint.get(&slot).copied().unwrap_or(0);
        assert!(
            budget.global >= limits.in_all || spent >= limits.per_slot,
            "an answer was refused with room for it in the slot and in all"
        );
    }
    kani::cover!(admitted && before > 0, "an answer admitted beside others");
    kani::cover!(!admitted, "an answer refused");
}
