//! Kani proofs of the listings: which listing goes when the set is full.

use crate::directory::listings;

/// The listing that goes is the one with the oldest stamp, and among equal stamps the one that
/// arrived first, whatever order the entries come in, so no id spelling decides a tie and two runs
/// over the same ads keep the same listings.
#[kani::proof]
#[kani::unwind(5)]
fn the_stalest_listing_is_the_oldest_then_the_first_to_arrive() {
    let names: [u8; 3] = [0, 1, 2];
    let instants: [u8; 3] = [kani::any(), kani::any(), kani::any()];
    let arrivals: [u8; 3] = [kani::any(), kani::any(), kani::any()];
    kani::assume(
        arrivals[0] != arrivals[1] && arrivals[1] != arrivals[2] && arrivals[0] != arrivals[2],
    );
    let entries = [
        (&names[0], (instants[0], arrivals[0])),
        (&names[1], (instants[1], arrivals[1])),
        (&names[2], (instants[2], arrivals[2])),
    ];

    let chosen = listings::stalest(entries.iter().copied());

    let Some(chosen) = chosen else {
        panic!("three entries have a stalest one");
    };
    let at = usize::from(*chosen);
    for other in 0..3 {
        assert!(
            (instants[at], arrivals[at]) <= (instants[other], arrivals[other]),
            "no entry is older, or as old and earlier to arrive"
        );
    }
    let reversed = [entries[2], entries[1], entries[0]];
    assert_eq!(
        listings::stalest(reversed.iter().copied()),
        Some(chosen),
        "the order of the entries does not change the choice"
    );
    let decided_by_arrival = (0..3).any(|other| other != at && instants[at] == instants[other]);
    kani::cover!(
        decided_by_arrival,
        "a tie of instants that the arrival decides is reachable"
    );
    kani::cover!(
        !decided_by_arrival,
        "an oldest instant that decides alone is reachable"
    );
}
