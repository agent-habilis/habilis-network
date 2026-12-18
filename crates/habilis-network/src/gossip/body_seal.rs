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

impl<Addressee> BodySeal<Addressee> {
    /// The seal of an app body, from the three facts that decide it. `to` is the addressee of a
    /// directed frame, `tag_seals` is the answer of `NodeApp::seals` for its tag, and `mesh_key` is
    /// whether the mesh has a password. A directed body is sealed by its tag and never by the mesh
    /// key, and a broadcast body is sealed by the mesh key whatever its tag.
    pub(super) fn of(to: Option<Addressee>, tag_seals: bool, mesh_key: bool) -> Self {
        match to {
            Some(addressee) if tag_seals => Self::ToAddressee(addressee),
            None if mesh_key => Self::MeshKey,
            Some(_) | None => Self::Plain,
        }
    }
}

#[cfg(kani)]
mod proofs;
