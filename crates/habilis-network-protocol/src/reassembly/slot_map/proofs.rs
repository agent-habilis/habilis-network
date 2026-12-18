//! Kani proofs of the completeness of a multipart body.

use crate::reassembly::slot_map::{self, SlotFill, SlotMap};

/// Four slots, each empty or holding a one byte tag of the body it got: the proof needs no heap and
/// no map.
struct ArrayMap {
    held: [Option<u8>; 4],
}

impl SlotMap for ArrayMap {
    fn has(&self, index: u32) -> bool {
        let at = usize::try_from(index).unwrap_or(usize::MAX);
        self.held.get(at).copied().flatten().is_some()
    }

    fn put(&mut self, index: u32, body: &str) {
        let at = usize::try_from(index).unwrap_or(usize::MAX);
        let tag = body.bytes().next().unwrap_or(0);
        if let Some(slot) = self.held.get_mut(at) {
            *slot = Some(tag);
        }
    }

    fn filled(&self) -> usize {
        self.held.iter().filter(|slot| slot.is_some()).count()
    }
}

/// A fill completes the group exactly when its index is below the total, its slot was empty, and
/// every index below the total is filled afterwards. A re-delivery changes nothing and never fires
/// the completion again, and no slot at or past the total is ever filled. One step of an induction:
/// the invariant holds before a fill and after it.
#[kani::proof]
#[kani::unwind(6)]
fn a_group_completes_exactly_when_the_last_missing_index_arrives() {
    let total: u32 = kani::any_where(|total: &u32| (2..=4).contains(total));
    let total_len = usize::try_from(total).unwrap_or(usize::MAX);
    let mut slots = ArrayMap {
        held: [
            if kani::any() { Some(kani::any()) } else { None },
            if kani::any() { Some(kani::any()) } else { None },
            if kani::any() { Some(kani::any()) } else { None },
            if kani::any() { Some(kani::any()) } else { None },
        ],
    };
    kani::assume(
        slots
            .held
            .iter()
            .enumerate()
            .all(|(at, slot)| slot.is_none() || at < total_len),
    );
    let index: u32 = kani::any_where(|index: &u32| *index <= 5);
    let before = slots.held;
    let was_filled = slots.has(index);

    let fill = slot_map::fill_slot(&mut slots, total, index, "z");

    let all_below_total_filled = (0..total_len).all(|at| slots.held[at].is_some());
    assert_eq!(
        fill == SlotFill::Complete,
        index < total && !was_filled && all_below_total_filled,
        "the group completes when its last missing index arrives, and only then"
    );
    if was_filled {
        assert_eq!(
            slots.held, before,
            "a re-delivery keeps the first body and changes nothing"
        );
    }
    assert!(
        slots
            .held
            .iter()
            .enumerate()
            .all(|(at, slot)| slot.is_none() || at < total_len),
        "no slot at or past the total is ever filled"
    );
    kani::cover!(fill == SlotFill::Complete, "completion is reachable");
    kani::cover!(
        fill == SlotFill::OutOfRange,
        "an index past the total is reachable"
    );
    kani::cover!(fill == SlotFill::Duplicate, "a re-delivery is reachable");
    kani::cover!(fill == SlotFill::Buffered, "a partial group is reachable");
}

/// What a repair asks for: for any group of up to four shards with any slots filled and any cap, the indexes are below the
/// total, none is held, they ascend, there are no more than the cap, and an incomplete group gets at least one when the cap
/// allows one. Not asking for a held shard, or for one past the total, or for none when one is missing, is the whole of it.
#[kani::proof]
#[kani::unwind(6)]
fn a_repair_asks_for_missing_shards_only_lowest_first_within_the_cap() {
    let total: u32 = kani::any_where(|total: &u32| (1..=4).contains(total));
    let total_len = usize::try_from(total).unwrap_or(usize::MAX);
    let slots = ArrayMap {
        held: [
            if kani::any() { Some(0) } else { None },
            if kani::any() { Some(0) } else { None },
            if kani::any() { Some(0) } else { None },
            if kani::any() { Some(0) } else { None },
        ],
    };
    kani::assume(
        slots
            .held
            .iter()
            .enumerate()
            .all(|(at, slot)| slot.is_none() || at < total_len),
    );
    let cap: usize = kani::any_where(|cap: &usize| *cap <= 4);

    let missing = slot_map::missing_indexes(&slots, total, cap);

    let held_below_total = slots.held[..total_len].iter().flatten().count();
    let wanted = total_len - held_below_total;
    assert!(missing.len() <= cap, "a repair asks for more than its cap");
    assert!(
        missing.len() == wanted.min(cap),
        "a repair asks for fewer than the missing shards that the cap allows"
    );
    let mut previous: Option<u32> = None;
    for index in &missing {
        assert!(*index < total, "a repair asks for a shard past the total");
        assert!(!slots.has(*index), "a repair asks for a shard that is held");
        assert!(
            previous.is_none_or(|before| before < *index),
            "the indexes of a repair do not ascend"
        );
        previous = Some(*index);
    }
    kani::cover!(wanted > cap && cap > 0, "a cap that cuts the list");
    kani::cover!(
        wanted > 0 && wanted <= cap,
        "every missing shard is asked for"
    );
    kani::cover!(wanted == 0, "a complete group has nothing to ask for");
}
