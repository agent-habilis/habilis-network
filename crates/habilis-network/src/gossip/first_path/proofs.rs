//! Kani proofs of the choice of a path, for every candidate and every rendezvous.

use crate::gossip::first_path::first_path;

/// The path is never the rendezvous, it is one of the candidates, and a candidate that is not the rendezvous
/// is never left with no path.
#[kani::proof]
fn the_path_is_never_the_rendezvous_and_a_usable_candidate_is_never_missed() {
    let first: Option<u8> = kani::any();
    let second: Option<u8> = kani::any();
    let rendezvous: Option<u8> = kani::any();
    kani::assume(first.is_none_or(|node| node < 3));
    kani::assume(second.is_none_or(|node| node < 3));
    kani::assume(rendezvous.is_none_or(|node| node < 3));

    let path = first_path([first, second], rendezvous);

    if let Some(node) = path {
        assert!(
            Some(node) != rendezvous,
            "the rendezvous is never the path of an answer"
        );
        assert!(
            Some(node) == first || Some(node) == second,
            "the path is one of the candidates"
        );
    }
    let usable = |candidate: Option<u8>| candidate.is_some() && candidate != rendezvous;
    if usable(first) || usable(second) {
        assert!(
            path.is_some(),
            "a candidate that is not the rendezvous gives a path"
        );
    }
    if usable(first) {
        assert_eq!(path, first, "the first usable candidate wins");
    }
    kani::cover!(
        first.is_some() && first == rendezvous && path == second && path.is_some(),
        "a first candidate that is the rendezvous does not hide the second"
    );
    kani::cover!(
        path.is_none() && first.is_some(),
        "no path: every candidate is the rendezvous"
    );
    kani::cover!(path.is_some() && path == first, "the first candidate wins");
}
