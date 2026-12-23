/// The cells in a repeatable random order: the same seed gives the same order, so a run that a neighbour cell
/// disturbed can be run again in the order that it had.
pub(crate) fn shuffled<T>(mut items: Vec<T>, seed: u64) -> Vec<T> {
    let mut state = seed;
    for last in (1..items.len()).rev() {
        let bound = u64::try_from(last + 1).expect("a cell count fits in 64 bits");
        let pick = usize::try_from(splitmix64(&mut state) % bound).expect("below the cell count");
        items.swap(last, pick);
    }
    items
}

fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut mixed = *state;
    mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    mixed ^ (mixed >> 31)
}

#[cfg(test)]
mod tests {
    use super::shuffled;

    fn cells() -> Vec<u32> {
        (0..14).collect()
    }

    #[test]
    fn the_same_seed_gives_the_same_order() {
        assert_eq!(shuffled(cells(), 7), shuffled(cells(), 7));
    }

    #[test]
    fn the_order_keeps_every_cell_once() {
        let mut order = shuffled(cells(), 7);
        order.sort_unstable();
        assert_eq!(order, cells());
    }

    #[test]
    fn some_seeds_give_another_order_than_the_table() {
        let moved = (0..8)
            .filter(|seed| shuffled(cells(), *seed) != cells())
            .count();
        assert!(moved >= 7, "only {moved} of 8 seeds moved a cell");
    }

    #[test]
    fn two_seeds_give_two_orders() {
        assert_ne!(shuffled(cells(), 1), shuffled(cells(), 2));
    }

    #[test]
    fn no_cell_or_one_cell_stays_as_it_is() {
        assert_eq!(shuffled(Vec::<u32>::new(), 3), Vec::<u32>::new());
        assert_eq!(shuffled(vec![9], 3), vec![9]);
    }
}
