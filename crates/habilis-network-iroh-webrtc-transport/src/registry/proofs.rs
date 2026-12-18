//! Kani proofs of the slot rules of the session registry, over two peers in an array.

use std::iter::Enumerate;
use std::marker::PhantomData;
use std::{array, slice};

use crate::registry::{Slot, SlotMap, SlotTable};

/// The peers of the proofs: `0..PEERS`.
const PEERS: usize = 2;

/// The slots as an array indexed by the peer.
#[derive(Debug)]
struct Cells {
    slots: [Option<Slot<u8>>; PEERS],
}

impl SlotMap<u8> for Cells {
    type Key = u8;

    fn get(&self, key: &u8) -> Option<&Slot<u8>> {
        self.slots[usize::from(*key)].as_ref()
    }

    fn get_mut(&mut self, key: &u8) -> Option<&mut Slot<u8>> {
        self.slots[usize::from(*key)].as_mut()
    }

    fn insert(&mut self, key: u8, slot: Slot<u8>) {
        self.slots[usize::from(key)] = Some(slot);
    }

    fn remove(&mut self, key: &u8) -> Option<Slot<u8>> {
        self.slots[usize::from(*key)].take()
    }

    fn clear(&mut self) {
        self.slots = array::from_fn(|_| None);
    }

    fn live_count(&self) -> usize {
        let mut live = 0;
        for slot in &self.slots {
            live += usize::from(slot.as_ref().is_some_and(|held| held.value.is_some()));
        }
        live
    }
}

/// What the proof expects a peer's slot to be: the generation it was reserved at and whether a value
/// filled it.
type Expected = Option<(u64, bool)>;

/// Any three steps of reserve, fulfil, remove, remove at a generation (a stale one among them) and clear,
/// over three peers: the table agrees with a plain oracle (a model that sits beside the code, not in it) at every step. A peer holds at most one slot, a
/// reservation is never live, a slot is filled only by the generation that reserved it, only the
/// generation that reserved a slot releases it (a stale generation leaves a newer slot alone), generations
/// are never reused, and the filled count is the number of live peers.
#[kani::proof]
#[kani::unwind(8)]
fn the_table_follows_the_slot_rules_for_any_steps() {
    let mut table: SlotTable<u8, Cells> = SlotTable {
        map: Cells {
            slots: array::from_fn(|_| None),
        },
        next_generation: 0,
        value: PhantomData,
    };
    let mut model: [Expected; PEERS] = [None; PEERS];
    let mut issued = 0u64;

    for _ in 0..3 {
        let peer: u8 = kani::any_where(|peer: &u8| usize::from(*peer) < PEERS);
        let place = usize::from(peer);
        let generation: u64 = kani::any_where(|generation: &u64| *generation <= issued);
        let step: u8 = kani::any_where(|step: &u8| *step < 5);
        match step {
            0 => {
                let reserved = table.reserve(peer);
                assert_eq!(
                    reserved.is_some(),
                    model[place].is_none(),
                    "one slot for a peer"
                );
                if let Some(given) = reserved {
                    assert_eq!(given, issued, "a generation is new");
                    model[place] = Some((given, false));
                    issued += 1;
                }
            }
            1 => {
                let filled = table.fulfil(&peer, generation, 9);
                let expected = model[place].is_some_and(|(held, full)| held == generation && !full);
                assert_eq!(
                    filled, expected,
                    "only the generation that reserved a slot fills it, once"
                );
                if filled {
                    model[place] = Some((generation, true));
                }
            }
            2 => {
                let live = table.remove(&peer);
                assert_eq!(
                    live,
                    model[place].is_some_and(|(_, full)| full),
                    "remove reports a filled slot"
                );
                model[place] = None;
            }
            3 => {
                let live = table.remove_if_generation(&peer, generation);
                let matches = model[place].is_some_and(|(held, _)| held == generation);
                assert_eq!(
                    live,
                    matches && model[place].is_some_and(|(_, full)| full),
                    "only the generation that reserved a slot releases it"
                );
                if matches {
                    model[place] = None;
                }
            }
            _ => {
                let live = table.clear();
                let filled: usize = model
                    .iter()
                    .filter(|held| held.is_some_and(|(_, full)| full))
                    .count();
                assert_eq!(live, filled, "clear reports the filled slots");
                model = [None; PEERS];
            }
        }

        let mut live = 0;
        let indexed_model: Enumerate<slice::Iter<'_, Expected>> = model.iter().enumerate();
        for (index, held) in indexed_model {
            let key = u8::try_from(index).expect("a peer index fits a byte");
            assert_eq!(
                table
                    .map
                    .get(&key)
                    .map(|slot| (slot.generation, slot.value.is_some())),
                *held,
                "the slot is the model's: its generation, and filled or not"
            );
            assert_eq!(
                table.is_live(&key),
                held.is_some_and(|(_, full)| full),
                "a reservation is not live, a filled slot is"
            );
            live += usize::from(held.is_some_and(|(_, full)| full));
        }
        assert_eq!(
            table.map.live_count(),
            live,
            "the filled count is the live peers"
        );
    }
    kani::cover!(issued >= 2, "two reservations");
    kani::cover!(
        model.iter().any(|held| held.is_some_and(|(_, full)| full)),
        "a live peer"
    );
    kani::cover!(
        model
            .iter()
            .any(|held| held.is_some_and(|(held, full)| held > 0 && !full)),
        "a newer reservation"
    );
}
