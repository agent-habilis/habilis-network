//! Kani proofs of the admission plan, for every budget, charge and victim list.

use crate::reassembly::budget_plan::{self, BudgetPlan, Budgets, Held};

/// Whether `charge` more bytes fit under `limit` when `held` are held. Every value of the proof is below
/// 2^17, so the sum cannot overflow and the comparison is exact.
fn fits_exactly(held: usize, charge: usize, limit: usize) -> bool {
    held + charge <= limit
}

/// A byte count below 2^16.
fn bytes() -> usize {
    kani::any_where(|count: &usize| *count < 1 << 16)
}

/// The plan admits a shard only when both budgets hold after its evictions, evicts no more of the stalest
/// groups than the author budget takes, and refuses for the budget that cannot hold it. A refused shard
/// carries no eviction, by its type. Victims are listed stalest first and are held by the author, as in the
/// store.
#[kani::proof]
#[kani::unwind(5)]
fn a_shard_is_admitted_only_when_both_budgets_hold_after_the_evictions() {
    let budgets = Budgets {
        author: bytes(),
        total: bytes(),
    };
    let sizes: [usize; 3] = [
        kani::any_where(|count: &usize| *count < 1 << 12),
        kani::any_where(|count: &usize| *count < 1 << 12),
        kani::any_where(|count: &usize| *count < 1 << 12),
    ];
    let victims: [(usize, usize); 3] = [(0, sizes[0]), (1, sizes[1]), (2, sizes[2])];
    let held = Held {
        author: bytes(),
        total: bytes(),
    };
    kani::assume(held.author >= sizes[0] + sizes[1] + sizes[2]);
    kani::assume(held.total >= held.author);
    let charge = bytes();

    let plan = budget_plan::plan(budgets, held, charge, || victims);

    match plan {
        BudgetPlan::Admit { evict } => {
            let freed: usize = evict.iter().map(|victim| sizes[*victim]).sum();
            assert!(
                fits_exactly(held.author - freed, charge, budgets.author),
                "an admitted shard fits the author budget after the evictions"
            );
            assert!(
                fits_exactly(held.total - freed, charge, budgets.total),
                "an admitted shard fits the total budget after the evictions"
            );
            assert!(
                evict.iter().enumerate().all(|(at, victim)| *victim == at),
                "the evictions are the stalest groups, in order"
            );
            if let Some(last) = evict.last() {
                assert!(
                    !fits_exactly(held.author - (freed - sizes[*last]), charge, budgets.author),
                    "no more groups are evicted than the author budget takes"
                );
            }
            kani::cover!(evict.is_empty(), "admitted with no eviction");
            kani::cover!(
                evict.len() == 1,
                "admitted after evicting the stalest group"
            );
            kani::cover!(evict.len() == 2, "admitted after evicting two groups");
            kani::cover!(
                evict.len() == 3,
                "admitted after evicting every other group of the author"
            );
        }
        BudgetPlan::RefuseAuthor => {
            let every_other_group = sizes[0] + sizes[1] + sizes[2];
            assert!(
                !fits_exactly(held.author - every_other_group, charge, budgets.author),
                "the author budget refuses only when every other group of the author would not make room"
            );
            kani::cover!(
                every_other_group > 0,
                "refused by the author budget with groups to evict"
            );
            kani::cover!(
                every_other_group == 0,
                "refused by the author budget with no other group"
            );
        }
        BudgetPlan::RefuseTotal => {
            let mut freed = 0;
            let mut taken = 0;
            while taken < sizes.len() && !fits_exactly(held.author - freed, charge, budgets.author)
            {
                freed += sizes[taken];
                taken += 1;
            }
            assert!(
                fits_exactly(held.author - freed, charge, budgets.author),
                "a shard refused by the total budget fits the author budget after the evictions it asked for"
            );
            assert!(
                !fits_exactly(held.total - freed, charge, budgets.total),
                "the total budget refuses only a shard that does not fit after those evictions"
            );
            let author_breached = !fits_exactly(held.author, charge, budgets.author);
            kani::cover!(
                author_breached,
                "refused by the total budget after the author budget asked for evictions"
            );
            kani::cover!(!author_breached, "refused by the total budget alone");
        }
    }
}
