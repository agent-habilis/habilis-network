//! Kani proofs of the rounds of a chunk fetch, for every count of rounds.

use crate::chunk_fetch::chunk_client;
use crate::util::tuning::CHUNK_BUSY_WAITS;

/// The fetch asks again exactly while a holder is left and the waits are not spent, so it makes at most
/// `CHUNK_BUSY_WAITS + 1` rounds, and one round more is asked for only if some holder did not fail. The map is asked
/// by the same rule as a chunk.
#[kani::proof]
fn the_fetch_makes_at_most_one_round_more_than_its_waits_and_stops_when_no_holder_is_left() {
    let rounds_done: usize = kani::any_where(|rounds: &usize| *rounds <= CHUNK_BUSY_WAITS + 2);
    let holders_left: bool = kani::any();

    let again = chunk_client::another_round(rounds_done, holders_left);

    assert_eq!(
        again,
        holders_left && rounds_done <= CHUNK_BUSY_WAITS,
        "another round only while a holder is left and the waits are not spent"
    );
    if rounds_done > CHUNK_BUSY_WAITS {
        assert!(!again, "no round after the last wait");
    }
    if !holders_left {
        assert!(!again, "no round when every holder failed");
    }
    kani::cover!(again, "another round");
    kani::cover!(!again && holders_left, "the waits are spent");
}
