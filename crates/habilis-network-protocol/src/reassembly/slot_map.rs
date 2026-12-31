//! The slots of one partial multipart body, behind a seam so a proof can use a small map.

use std::collections::BTreeMap;
use std::iter;
use std::ops::RangeInclusive;

/// The slots of a group, by index. Production holds a `BTreeMap`, which never allocates by `total`;
/// a proof holds a small array.
pub(super) trait SlotMap {
    /// Whether the slot `index` is filled.
    fn has(&self, index: u32) -> bool;
    /// Fills the slot `index` with `body`, replacing what it held.
    fn put(&mut self, index: u32, body: &str);
    /// How many slots are filled.
    fn filled(&self) -> usize;
}

impl SlotMap for BTreeMap<u32, String> {
    fn has(&self, index: u32) -> bool {
        self.contains_key(&index)
    }

    fn put(&mut self, index: u32, body: &str) {
        self.insert(index, body.to_owned());
    }

    fn filled(&self) -> usize {
        self.len()
    }
}

/// What filling a slot did to its group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SlotFill {
    /// The index is not below the total: no slot of the group, so nothing was filled.
    OutOfRange,
    /// The slot was filled already: the first body stays, and the group is as it was.
    Duplicate,
    /// A slot was filled, and the group still lacks one.
    Buffered,
    /// Every index below the total is filled.
    Complete,
}

/// Fills slot `index` of a group of `total` shards with `body`; the first body of a slot stays. A
/// group is complete when every index below `total` is filled: only a slot below `total` is ever filled, so the count of filled slots
/// reaching `total` means that none is missing.
pub(super) fn fill_slot<Slots: SlotMap>(
    slots: &mut Slots,
    total: u32,
    index: u32,
    body: &str,
) -> SlotFill {
    if index >= total {
        return SlotFill::OutOfRange;
    }
    if slots.has(index) {
        return SlotFill::Duplicate;
    }
    slots.put(index, body);
    if u64::try_from(slots.filled()) == Ok(u64::from(total)) {
        SlotFill::Complete
    } else {
        SlotFill::Buffered
    }
}

/// The ranges of indexes below `total` that `held` does not name, lowest first: at most
/// `max_ranges` ranges of at most `max_shards` indexes in all. `held` is in ascending order, and the
/// walk ends where a limit is reached.
pub(super) fn missing_ranges(
    held: impl Iterator<Item = u32>,
    total: u32,
    max_shards: u32,
    max_ranges: usize,
) -> Vec<RangeInclusive<u32>> {
    let mut ranges: Vec<RangeInclusive<u32>> = Vec::new();
    let mut next = 0;
    let mut left = max_shards;
    for index in held.chain(iter::once(total)) {
        if left == 0 || ranges.len() == max_ranges {
            break;
        }
        if index > next {
            let count = (index - next).min(left);
            ranges.push(next..=next + (count - 1));
            left -= count;
        }
        next = index.saturating_add(1);
    }
    ranges
}

#[cfg(kani)]
mod proofs;
