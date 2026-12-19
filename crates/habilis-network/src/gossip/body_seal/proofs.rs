//! Kani proofs of the seal rule, for every combination of its three facts.

use crate::gossip::body_seal::{BodySeal, Sealing};

/// A directed body is never sealed with the mesh key and a broadcast body is never sealed to an addressee.
/// A broadcast body on a passworded mesh is never plain, whatever its tag says.
#[kani::proof]
fn a_directed_body_is_never_mesh_sealed_and_a_passworded_broadcast_is_never_plain() {
    let to: Option<u8> = kani::any();
    let tag_seals: bool = kani::any();
    let mesh_key: bool = kani::any();

    let seal = BodySeal::of(
        to,
        Sealing {
            tag_seals,
            mesh_key,
        },
    );

    match to {
        Some(addressee) => {
            assert!(
                seal != BodySeal::MeshKey,
                "the mesh key seals a broadcast, never a directed body"
            );
            assert_eq!(
                seal == BodySeal::ToAddressee(addressee),
                tag_seals,
                "a directed body is sealed to its addressee exactly when its tag seals"
            );
        }
        None => {
            assert!(
                !matches!(seal, BodySeal::ToAddressee(_)),
                "a broadcast has no addressee to seal to"
            );
            assert_eq!(
                seal == BodySeal::MeshKey,
                mesh_key,
                "a broadcast body is sealed exactly when the mesh has a password"
            );
        }
    }
    kani::cover!(
        matches!(seal, BodySeal::ToAddressee(_)),
        "a directed body that seals"
    );
    kani::cover!(
        to.is_some() && !tag_seals && seal == BodySeal::Plain,
        "a directed body of a tag that does not seal"
    );
    kani::cover!(
        to.is_none() && !tag_seals && seal == BodySeal::MeshKey,
        "a broadcast of a tag that does not seal, on a passworded mesh"
    );
    kani::cover!(
        to.is_none() && !mesh_key && seal == BodySeal::Plain,
        "a broadcast on a mesh with no password"
    );
}
