//! Kani proofs of the gate rule for the paths of a connection, over every set of up to three paths.

use crate::underlay::open_path::OpenPath;

/// A symbolic set of up to three open paths.
fn any_paths() -> ([OpenPath; 3], usize) {
    let count: usize = kani::any();
    kani::assume(count <= 3);
    let mut paths = [OpenPath {
        relay: false,
        selected: false,
    }; 3];
    for path in &mut paths[..count] {
        *path = OpenPath {
            relay: kani::any(),
            selected: kani::any(),
        };
    }
    (paths, count)
}

/// What a writer trusts, an inbound connection trusts too: the inbound rule is the wider one, so a hop that
/// a writer can send to is never refused on the way in.
#[kani::proof]
#[kani::unwind(4)]
fn a_path_that_a_writer_trusts_is_trusted_inbound_too() {
    let (paths, count) = any_paths();
    let paths = &paths[..count];

    if OpenPath::any_direct_for_writer(paths.iter().copied()) {
        assert!(
            OpenPath::any_direct_for_inbound(paths.iter().copied()),
            "a selected direct path is an open direct path"
        );
    }
    kani::cover!(
        OpenPath::any_direct_for_writer(paths.iter().copied()),
        "a writer trusts the paths"
    );
}

/// The two rules differ exactly where iroh leaves the accepting end with no selected path: an open direct
/// path that is not selected is trusted inbound and not by a writer.
#[kani::proof]
#[kani::unwind(4)]
fn only_the_inbound_rule_trusts_a_direct_path_that_is_not_selected() {
    let (paths, count) = any_paths();
    let paths = &paths[..count];

    let writer = OpenPath::any_direct_for_writer(paths.iter().copied());
    let inbound = OpenPath::any_direct_for_inbound(paths.iter().copied());

    let mut selected_direct = false;
    let mut unselected_direct = false;
    for path in paths {
        selected_direct |= path.selected && !path.relay;
        unselected_direct |= !path.selected && !path.relay;
    }
    assert_eq!(
        writer, selected_direct,
        "a writer trusts exactly a selected path that is not the relay"
    );
    assert_eq!(
        inbound,
        selected_direct || unselected_direct,
        "an inbound connection trusts exactly an open path that is not the relay, selected or not"
    );
    kani::cover!(
        inbound && !writer,
        "an open direct path that is not selected"
    );
    kani::cover!(count == 0 && !inbound, "no path is open");
}
