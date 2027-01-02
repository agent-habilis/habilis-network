//! The admission of one shard: the plan of the budgets, applied to the groups and to the ledger in one step.

use super::budget_plan::{self, BudgetPlan, Budgets, Held};
use super::byte_ledger::{AuthorBytes, ByteLedger};

/// The partial groups of a store, behind a seam so a proof can use a small map.
pub(super) trait PartialGroups {
    /// The author and the id of a group.
    type Key: Clone + PartialEq;
    /// The signer of the shards of a group.
    type Author: Copy + PartialEq;
    /// A partial group.
    type Group;

    /// The author of the group `key`.
    fn author_of(key: &Self::Key) -> Self::Author;
    /// The bytes that `group` is charged.
    fn bytes_of(group: &Self::Group) -> usize;
    /// The groups that `may_go` accepts with the bytes each is charged, the stalest first.
    fn stalest_first(
        &self,
        may_go: impl Fn(&Self::Key) -> bool,
    ) -> impl Iterator<Item = (Self::Key, usize)>;
    /// Takes the group `key` out.
    fn remove(&mut self, key: &Self::Key) -> Option<Self::Group>;
}

/// Makes room for `charge` more bytes in the group `key`, by the plan of [`budget_plan::plan`]: an admitted shard
/// evicts the groups of the plan, and a refused one changes nothing. Only the other groups of the same author may go.
/// The caller charges the shard. Returns the plan, for the log.
pub(super) fn admit<Groups, Map>(
    groups: &mut Groups,
    ledger: &mut ByteLedger<Map>,
    budgets: Budgets,
    key: &Groups::Key,
    charge: usize,
) -> BudgetPlan<Groups::Key>
where
    Groups: PartialGroups,
    Map: AuthorBytes<Groups::Author>,
{
    let held = Held {
        author: ledger.held_by(&Groups::author_of(key)),
        total: ledger.total,
    };
    let may_go =
        |other: &Groups::Key| Groups::author_of(other) == Groups::author_of(key) && other != key;
    let plan = budget_plan::plan(budgets, held, charge, || groups.stalest_first(may_go));
    if let BudgetPlan::Admit { evict: victims } = &plan {
        for victim in victims {
            evict(groups, ledger, victim);
        }
    }
    plan
}

/// Takes the group `key` out and releases the bytes that it was charged.
pub(super) fn evict<Groups, Map>(
    groups: &mut Groups,
    ledger: &mut ByteLedger<Map>,
    key: &Groups::Key,
) -> Option<Groups::Group>
where
    Groups: PartialGroups,
    Map: AuthorBytes<Groups::Author>,
{
    let group = groups.remove(key)?;
    ledger.release(Groups::author_of(key), Groups::bytes_of(&group));
    Some(group)
}

#[cfg(kani)]
mod proofs;
