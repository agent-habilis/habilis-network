//! Kani proofs of the rounds of a chunk fetch, for every count of rounds.

use crate::chunk_fetch::chunk_client::{self, BusyWaits};

/// The fetch asks again exactly while a holder is left and the waits are not spent, so it makes at most
/// `waits + 1` rounds, and one round more is asked for only if some holder did not fail. The map and a chunk are asked
// by the same rule, each with its own waits.
#[kani::proof]
#[kani::unwind(6)]
fn the_fetch_makes_at_most_one_round_more_than_its_waits_and_stops_when_no_holder_is_left() {
    let waits: usize = kani::any_where(|waits: &usize| *waits <= 4);
    let rounds_done: usize = kani::any_where(|rounds: &usize| *rounds <= waits + 2);
    let holders_left: bool = kani::any();

    let again = chunk_client::another_round(rounds_done, BusyWaits(waits), holders_left);

    assert_eq!(
        again,
        holders_left && rounds_done <= waits,
        "another round only while a holder is left and the waits are not spent"
    );
    if rounds_done > waits {
        assert!(!again, "no round after the last wait");
    }
    if !holders_left {
        assert!(!again, "no round when every holder failed");
    }
    // Asked again and again while a holder is left, the fetch stops after the waits and one round more.
    let mut rounds = 1;
    while chunk_client::another_round(rounds, BusyWaits(waits), true) {
        rounds += 1;
    }
    assert_eq!(
        rounds,
        waits + 1,
        "a fetch that every holder keeps busy makes the first round and one for each wait, and no more"
    );
    kani::cover!(again, "another round");
    kani::cover!(!again && holders_left, "the waits are spent");
}
