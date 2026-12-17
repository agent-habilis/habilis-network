//! Kani proofs of the listings: what an ad is, and which listing goes when the set is full.

use crate::directory::listings::{self, Seen};

/// An ad is a new mesh, an update, or nothing, by the peer count that the listings hold for it: a
/// mesh they do not hold is found, a changed count is an update, and a re-ad that says the same is no
/// event.
#[kani::proof]
fn an_ad_is_found_updated_or_unchanged_by_the_known_peer_count() {
    let known: Option<usize> = if kani::any() { Some(kani::any()) } else { None };
    let peers: usize = kani::any();

    let seen = listings::classify(known, peers);

    match known {
        None => assert_eq!(seen, Seen::Found, "an unknown mesh is found"),
        Some(count) if count == peers => {
            assert_eq!(seen, Seen::Unchanged, "the same count is no event");
        }
        Some(_) => assert_eq!(seen, Seen::Updated, "a new count is an update"),
    }
    kani::cover!(seen == Seen::Unchanged, "an unchanged re-ad is reachable");
    kani::cover!(seen == Seen::Updated, "an update is reachable");
}

/// The listing that goes is the one with the oldest stamp, and among equal stamps the least id, whatever
/// order the entries come in, so two runs over the same ads keep the same listings.
#[kani::proof]
#[kani::unwind(5)]
fn the_stalest_listing_is_the_oldest_then_the_least_id() {
    let ids: [u8; 3] = [kani::any(), kani::any(), kani::any()];
    let stamps: [u8; 3] = [kani::any(), kani::any(), kani::any()];
    kani::assume(ids[0] != ids[1] && ids[1] != ids[2] && ids[0] != ids[2]);
    let entries = [
        (&ids[0], stamps[0]),
        (&ids[1], stamps[1]),
        (&ids[2], stamps[2]),
    ];

    let chosen = listings::stalest(entries.iter().copied());

    let Some(chosen) = chosen else {
        panic!("three entries have a stalest one");
    };
    let at = ids.iter().position(|id| id == chosen);
    let Some(at) = at else {
        panic!("the stalest is one of the entries");
    };
    for other in 0..3 {
        assert!(
            (stamps[at], ids[at]) <= (stamps[other], ids[other]),
            "no entry is older, or as old with a lesser id"
        );
    }
    let reversed = [entries[2], entries[1], entries[0]];
    assert_eq!(
        listings::stalest(reversed.iter().copied()),
        Some(chosen),
        "the order of the entries does not change the choice"
    );
    kani::cover!(stamps[0] == stamps[1], "a tie of stamps is reachable");
}
