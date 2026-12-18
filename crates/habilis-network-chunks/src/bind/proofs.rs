//! Kani proofs of the version gate of a file binding, for every size and mtime.

use crate::bind::Bind;
use crate::{FileId, Root};

/// A binding gives its root to the version that it was made for and to no other: the same size and the same mtime, and
/// nothing else, whatever the key.
#[kani::proof]
fn a_binding_gives_its_root_only_to_the_version_that_was_bound() {
    let root = Root::from_bytes([7; 32]);
    let bound = FileId::new(String::new(), kani::any(), kani::any());
    let looked = FileId::new(String::new(), kani::any(), kani::any());
    let bind = Bind::of(&bound, root);

    let answer = bind.root_for(&looked);

    assert_eq!(
        answer.is_some(),
        looked.size == bound.size && looked.mtime == bound.mtime,
        "the root goes exactly to a file of the size and mtime that were bound"
    );
    assert_eq!(
        bind.root_for(&bound),
        Some(root),
        "the version that was bound gets its root"
    );
    if let Some(given) = answer {
        assert_eq!(
            given, root,
            "the root that is given is the one that was bound"
        );
    }
    kani::cover!(answer.is_some(), "the same version");
    kani::cover!(looked.size != bound.size, "another size");
    kani::cover!(
        looked.size == bound.size && looked.mtime != bound.mtime,
        "the same size and another mtime"
    );
}
