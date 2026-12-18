//! Kani proofs of the fate of a frame before the roster gate, for every combination of its facts.

use std::cell::Cell;

use crate::gossip::ingest_gate::{Dedup, IngestGate};

/// A symbolic dedup.
fn any_dedup() -> Dedup {
    let pick: u8 = kani::any();
    match pick % 4 {
        0 => Dedup::Shard { group_done: false },
        1 => Dedup::Shard { group_done: true },
        2 => Dedup::Pulled,
        _ => Dedup::Plain { seen: kani::any() },
    }
}

/// Our own echo and a foreign mesh never read the dedup, so they mark nothing as seen, and they decide nothing else.
#[kani::proof]
fn our_own_echo_and_a_foreign_mesh_never_read_the_dedup() {
    let own: bool = kani::any();
    let mesh_is_ours: bool = kani::any();
    let dedup = any_dedup();
    let read = Cell::new(false);

    let gate = IngestGate::of(own, mesh_is_ours, || {
        read.set(true);
        dedup
    });

    assert_eq!(
        read.get(),
        !own && mesh_is_ours,
        "the dedup is read exactly for a frame of our mesh that is not our echo"
    );
    if own {
        assert_eq!(
            gate,
            IngestGate::Own,
            "our echo is ours whatever the mesh says"
        );
    }
    if !own && !mesh_is_ours {
        assert_eq!(gate, IngestGate::OtherMesh, "a foreign mesh is refused");
    }
    kani::cover!(gate == IngestGate::Own, "our echo");
    kani::cover!(gate == IngestGate::OtherMesh, "a foreign mesh");
    kani::cover!(matches!(gate, IngestGate::Fresh { .. }), "a fresh frame");
}

/// A pulled answer is never a repeat, a shard is never a repeat by the seen set, only a plain frame that was seen is a
/// repeat, and only a shard of a done group is a done group.
#[kani::proof]
fn a_pulled_answer_and_a_shard_are_never_repeats_by_the_seen_set() {
    let dedup = any_dedup();

    let gate = IngestGate::of(false, true, || dedup);

    if matches!(dedup, Dedup::Pulled | Dedup::Shard { .. }) {
        assert!(gate != IngestGate::Repeat, "only a plain frame is a repeat");
    }
    assert_eq!(
        gate == IngestGate::Fresh { pulled: true },
        dedup == Dedup::Pulled,
        "a pulled answer is fresh and says so"
    );
    assert_eq!(
        gate == IngestGate::Repeat,
        dedup == Dedup::Plain { seen: true },
        "a repeat is exactly a plain frame that was seen"
    );
    assert_eq!(
        gate == IngestGate::DoneGroup,
        dedup == Dedup::Shard { group_done: true },
        "a done group is exactly a shard of a surfaced group"
    );
    kani::cover!(gate == IngestGate::Repeat, "a repeat");
    kani::cover!(gate == IngestGate::DoneGroup, "a shard of a done group");
    kani::cover!(
        gate == IngestGate::Fresh { pulled: true },
        "a pulled answer"
    );
}
