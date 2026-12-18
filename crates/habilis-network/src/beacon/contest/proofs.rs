//! Kani proofs of the contest of two holders of one beacon.

use crate::beacon::Contest;

/// Of two holders with two different ids exactly one yields, and it is the one with the HIGHER id: the lower member
/// id keeps the rendezvous. No holder yields to itself. Both compute the answer from the same two ids, so the
/// contest always has a winner, and it never has two.
#[kani::proof]
fn exactly_one_of_two_different_holders_yields() {
    let first: u8 = kani::any();
    let second: u8 = kani::any();

    let first_yields = Contest {
        own: first,
        rival: second,
    }
    .own_yields();
    let second_yields = Contest {
        own: second,
        rival: first,
    }
    .own_yields();

    assert_eq!(
        first_yields,
        first > second,
        "the holder with the higher id yields"
    );
    assert_eq!(
        second_yields,
        second > first,
        "the holder with the higher id yields"
    );
    if first == second {
        assert!(
            !first_yields && !second_yields,
            "a holder does not yield to itself"
        );
    } else {
        assert!(
            first_yields != second_yields,
            "exactly one of two different holders yields"
        );
    }
    kani::cover!(first_yields, "the first holder yielding is reachable");
    kani::cover!(second_yields, "the second holder yielding is reachable");
    kani::cover!(first == second, "equal ids are reachable");
}
