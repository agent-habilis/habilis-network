//! Kani proofs of what a sweep keeps.

use crate::Live;

/// A chunk that a pass marked stays, a chunk that the store took after the pass began stays, and a chunk that is
/// neither is the garbage that the sweep exists for: the three cases are every case of the two facts.
#[kani::proof]
fn a_sweep_keeps_what_was_marked_and_what_arrived_during_the_pass_and_nothing_else() {
    let marked: bool = kani::any();
    let taken: bool = kani::any();

    let kept = Live::keeps(marked, taken);

    if marked {
        assert!(kept, "a marked chunk stays");
    }
    if taken {
        assert!(kept, "a chunk stored during the pass stays");
    }
    if !marked && !taken {
        assert!(!kept, "an unmarked chunk stored before the pass goes");
    }
    kani::cover!(
        taken && !marked && kept,
        "a chunk that arrived during the pass and is in no marked root"
    );
    kani::cover!(!marked && !taken && !kept, "garbage");
}
