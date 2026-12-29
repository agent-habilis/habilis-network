//! Kani proofs of the admission of a shard, with the real plan and the real ledger over three stored groups.

use crate::reassembly::admission::{self, PartialGroups};
use crate::reassembly::budget_plan::{BudgetPlan, Budgets};
use crate::reassembly::byte_ledger::{AuthorBytes, ByteLedger};

/// An author and a slot.
type Key = (usize, usize);

/// The slot of a group that the store does not hold yet.
const NEW_SLOT: usize = 3;

/// Three groups of two authors, the stalest first. An empty slot holds no bytes.
#[derive(Clone, Copy)]
struct Slots {
    authors: [usize; 3],
    bytes: [Option<usize>; 3],
}

impl Slots {
    /// The bytes of the group in `slot` when `author` signs it.
    fn held_in(&self, author: usize, slot: usize) -> usize {
        self.bytes[slot]
            .filter(|_| self.authors[slot] == author)
            .unwrap_or(0)
    }

    /// Whether both hold the same groups. Slot by slot: `==` of two arrays runs a loop over their bytes.
    fn holds_the_same_as(&self, other: &Self) -> bool {
        self.bytes[0] == other.bytes[0]
            && self.bytes[1] == other.bytes[1]
            && self.bytes[2] == other.bytes[2]
    }

    /// The bytes of the groups of `author`.
    fn held_by(&self, author: usize) -> usize {
        self.held_in(author, 0) + self.held_in(author, 1) + self.held_in(author, 2)
    }
}

impl PartialGroups for Slots {
    type Key = Key;
    type Author = usize;
    type Group = usize;

    fn author_of(key: &Key) -> usize {
        key.0
    }

    fn bytes_of(group: &usize) -> usize {
        *group
    }

    fn stalest_first(&self, may_go: impl Fn(&Key) -> bool) -> impl Iterator<Item = (Key, usize)> {
        let slots = *self;
        (0..3).filter_map(move |slot| {
            let bytes = slots.bytes[slot]?;
            let key = (slots.authors[slot], slot);
            may_go(&key).then_some((key, bytes))
        })
    }

    fn remove(&mut self, key: &Key) -> Option<usize> {
        self.bytes[key.1].take()
    }
}

/// The bytes that two authors hold.
struct TwoAuthors {
    held: [usize; 2],
}

impl AuthorBytes<usize> for TwoAuthors {
    fn held(&self, author: &usize) -> usize {
        self.held[*author]
    }

    fn hold(&mut self, author: usize, bytes: usize) {
        self.held[author] = bytes;
    }
}

/// Any group: absent, or of a count of bytes below 2^12, so that no sum of the proof overflows.
fn any_group() -> Option<usize> {
    let bytes: usize = kani::any_where(|count: &usize| *count > 0 && *count < 1 << 12);
    let is_held: bool = kani::any();
    is_held.then_some(bytes)
}

/// Any of the two authors.
fn any_author() -> usize {
    kani::any_where(|author: &usize| *author < 2)
}

/// The ledger that counts the groups of `slots` exactly.
fn ledger_of(slots: &Slots) -> ByteLedger<TwoAuthors> {
    let held = [slots.held_by(0), slots.held_by(1)];
    ByteLedger {
        total: held[0] + held[1],
        authors: TwoAuthors { held },
    }
}

/// One step of an induction: the ledger counts the groups exactly before the admission and after it, an admitted shard
/// fits both budgets, a refused one changes nothing, and an author evicts only its own other groups. The step ends before
/// the charge, which `ByteLedger::charge` adds.
#[kani::proof]
#[kani::unwind(5)]
fn an_admission_keeps_the_ledger_equal_to_the_groups_and_inside_the_budgets() {
    let mut slots = Slots {
        authors: [any_author(), any_author(), any_author()],
        bytes: [any_group(), any_group(), any_group()],
    };
    let mut ledger = ledger_of(&slots);
    let budgets = Budgets {
        author: kani::any_where(|limit: &usize| *limit < 1 << 14),
        total: kani::any_where(|limit: &usize| *limit < 1 << 14),
    };
    let author = any_author();
    let slot: usize = kani::any_where(|slot: &usize| *slot <= NEW_SLOT);
    kani::assume(slot == NEW_SLOT || slots.held_in(author, slot) > 0);
    let charge: usize = kani::any_where(|count: &usize| *count < 1 << 12);
    let before = slots;

    let plan = admission::admit(&mut slots, &mut ledger, budgets, &(author, slot), charge);

    let counted = ledger_of(&slots);
    assert!(
        ledger.total == counted.total
            && ledger.held_by(&0) == counted.held_by(&0)
            && ledger.held_by(&1) == counted.held_by(&1),
        "every byte of an evicted group leaves the ledger, and no other byte does"
    );
    let other = 1 - author;
    assert_eq!(
        slots.held_by(other),
        before.held_by(other),
        "an author pushes out no group of another author"
    );
    if slot != NEW_SLOT {
        assert!(
            slots.bytes[slot] == before.bytes[slot],
            "the group of the shard is no victim of its own shard"
        );
    }
    if let BudgetPlan::Admit { evict } = &plan {
        assert!(
            ledger.held_by(&author) + charge <= budgets.author
                && ledger.total + charge <= budgets.total,
            "the charge of an admitted shard fits both budgets"
        );
        kani::cover!(evict.is_empty(), "admitted with no eviction");
        kani::cover!(evict.len() == 2, "admitted after two evictions");
        kani::cover!(
            evict.len() == 1 && slots.held_by(other) > 0,
            "admitted after one eviction, beside another author"
        );
    } else {
        assert!(
            slots.holds_the_same_as(&before),
            "a refused shard evicts nothing"
        );
        kani::cover!(
            slots.held_by(author) > 0,
            "refused with groups of the author"
        );
    }
}
