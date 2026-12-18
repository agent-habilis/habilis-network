//! The one rule of how an app body is sealed, written once for the sender and the receiver.

/// How the body of an app frame is sealed on the wire. `Addressee` is the key that names the one
/// recipient of a directed frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BodySeal<Addressee> {
    /// Sealed to the x25519 key of the addressee: a directed body of a tag that seals.
    ToAddressee(Addressee),
    /// Sealed with the mesh key that every member holds: a broadcast body on a passworded mesh.
    MeshKey,
    /// Not sealed: the signature authenticates the body.
    Plain,
}

/// What the tag and the mesh say about sealing a body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Sealing {
    /// The answer of `NodeApp::seals` for the tag of the frame.
    pub(super) tag_seals: bool,
    /// The mesh has a password.
    pub(super) mesh_key: bool,
}

impl<Addressee> BodySeal<Addressee> {
    /// The seal of an app body, from the facts that decide it. `to` is the addressee of a
    /// directed frame, and `sealing` is what its tag and its mesh say. A directed body is sealed by its tag and never by the mesh
    /// key, and a broadcast body is sealed by the mesh key whatever its tag.
    pub(super) fn of(to: Option<Addressee>, sealing: Sealing) -> Self {
        match to {
            Some(addressee) if sealing.tag_seals => Self::ToAddressee(addressee),
            None if sealing.mesh_key => Self::MeshKey,
            Some(_) | None => Self::Plain,
        }
    }
}

#[cfg(kani)]
mod proofs;
