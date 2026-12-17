//! Kani proofs of the completeness of a multipart body.

use crate::reassembly::slot_map::{self, SlotFill, SlotMap};

/// Four slots, as flags: the proof needs no heap and no map.
struct ArrayMap {
    filled: [bool; 4],
}

impl SlotMap for ArrayMap {
    fn has(&self, index: u32) -> bool {
        let at = usize::try_from(index).unwrap_or(usize::MAX);
        self.filled.get(at).copied().unwrap_or(false)
    }

    fn put(&mut self, index: u32, _body: &str) {
        let at = usize::try_from(index).unwrap_or(usize::MAX);
        if let Some(slot) = self.filled.get_mut(at) {
            *slot = true;
        }
    }

    fn filled(&self) -> usize {
        self.filled.iter().filter(|slot| **slot).count()
    }
}

/// A group completes only when every index below its total is filled, whatever indexes arrive, the
/// ones past the total and the repeats included. One step of an induction: the invariant holds
/// before a fill and after it.
#[kani::proof]
#[kani::unwind(6)]
fn a_group_completes_only_when_every_index_below_the_total_is_filled() {
    let total: u32 = kani::any_where(|total: &u32| (2..=4).contains(total));
    let mut slots = ArrayMap {
        filled: [kani::any(), kani::any(), kani::any(), kani::any()],
    };
    kani::assume(
        slots
            .filled
            .iter()
            .enumerate()
            .all(|(at, slot)| !*slot || at < total as usize),
    );
    let index: u32 = kani::any_where(|index: &u32| *index <= 5);

    let fill = slot_map::fill_slot(&mut slots, total, index, "");

    let below_total_all_filled = (0..total as usize).all(|at| slots.filled[at]);
    if fill == SlotFill::Complete {
        assert!(
            below_total_all_filled,
            "a complete group has no missing index"
        );
    }
    if fill == SlotFill::OutOfRange {
        assert!(
            index >= total,
            "only an index past the total is out of range"
        );
    }
    assert!(
        slots
            .filled
            .iter()
            .enumerate()
            .all(|(at, slot)| !*slot || at < total as usize),
        "no slot at or past the total is ever filled"
    );
    kani::cover!(fill == SlotFill::Complete, "completion is reachable");
    kani::cover!(
        fill == SlotFill::OutOfRange,
        "an index past the total is reachable"
    );
    kani::cover!(fill == SlotFill::Buffered, "a partial group is reachable");
}
