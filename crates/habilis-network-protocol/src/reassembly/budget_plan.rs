//! What a shard costs against the byte budgets, decided before anything is evicted.

/// The two byte limits that one incoming shard is checked against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Budgets {
    /// What one author may hold across its partial groups.
    pub(super) author: usize,
    /// What every author may hold together.
    pub(super) total: usize,
}

/// The bytes held now: by the author of the shard, and by all authors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Held {
    pub(super) author: usize,
    pub(super) total: usize,
}

/// What to do with one incoming shard. Only `Admit` carries evictions, so a refused shard changes nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum BudgetPlan<Victim> {
    /// Buffer the shard after evicting these groups, the stalest of its author first.
    Admit { evict: Vec<Victim> },
    /// The author budget cannot hold the shard even when every other group of the author goes.
    RefuseAuthor,
    /// The total budget cannot hold the shard, whatever the author evicts: evicting across authors would let a
    /// Sybil stream push out honest transfers.
    RefuseTotal,
}

/// Whether `charge` more bytes fit under `limit` when `held` are held, with no overflow.
fn fits(held: usize, charge: usize, limit: usize) -> bool {
    limit.checked_sub(held).is_some_and(|room| charge <= room)
}

/// Plans the admission of a shard that costs `charge`. The author budget is made room for by evicting the
/// groups of `victims` in order, the stalest of the author first, and no more of them than that takes; a victim
/// is held by the author, so the evictions never free more than the author holds. The total budget is then
/// checked against what those evictions free. Nothing is evicted unless the shard is admitted.
///
/// `victims` runs only when the author budget is breached, so the common shard does not scan the groups.
pub(super) fn plan<Victim, Victims: IntoIterator<Item = (Victim, usize)>>(
    budgets: Budgets,
    held: Held,
    charge: usize,
    victims: impl FnOnce() -> Victims,
) -> BudgetPlan<Victim> {
    let mut evict: Vec<Victim> = Vec::new();
    let mut freed: usize = 0;
    if !fits(held.author, charge, budgets.author) {
        let mut stalest_first = victims().into_iter();
        while !fits(held.author - freed, charge, budgets.author) {
            let Some((victim, bytes)) = stalest_first.next() else {
                return BudgetPlan::RefuseAuthor;
            };
            evict.push(victim);
            freed += bytes;
        }
    }
    if fits(held.total - freed, charge, budgets.total) {
        BudgetPlan::Admit { evict }
    } else {
        BudgetPlan::RefuseTotal
    }
}

#[cfg(kani)]
mod proofs;
