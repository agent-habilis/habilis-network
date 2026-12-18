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
