//! [`MeshProof`] — a per-frame keyed MAC proving the sender knows the mesh credential.
//!
//! [`super::MeshTag`] stops a frame from naming the mesh id in clear, but it is a *static* value:
//! anything derived once from the id and never again. A peer that only ever subscribed to the
//! gossip topic (no `MeshId`, see `docs/mesh-hash.md`) can read one signed frame off the wire,
//! copy its `mesh` tag verbatim into a brand new frame of its own, and sign that frame with its
//! own key — the signature covers the copied tag, so it still verifies, and the tag still
//! matches. `MeshProof` closes that gap: it is a BLAKE3 keyed hash, under a key derived from the
//! mesh credential, over the frame's own canonical bytes (the same bytes the author's signature
//! covers). Forging a frame that carries someone else's tag now also needs the credential itself,
//! not just one overheard frame.

use std::{fmt, str};

use serde::de::Error;
use serde::{Deserialize, Deserializer, Serialize};

use crate::identity::{decode_lower_hex_32, encode_lower_hex_32};

use super::MeshId;

/// Domain string for the `MeshId` → frame-MAC key derivation, via BLAKE3's `derive_key`.
/// Distinct from [`super::mesh_tag::WIRE_TAG_DOMAIN`] (a different field, a different purpose) and
/// from every other `blake3::derive_key` context in the workspace, so this key can never coincide
/// with the wire tag or with another crate's derived key. Versioned: bumping it makes every
/// existing mesh id key differently, which is a wire-incompatible change.
const FRAME_MAC_DOMAIN: &str = "habilis-network-protocol message mesh frame mac v1";

/// A 32-byte keyed MAC over a message's canonical bytes, proving the author knows the mesh
/// credential (the [`MeshId`]) — not just an overheard [`super::MeshTag`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MeshProof([u8; 32]);

impl MeshProof {
    /// The all-zero placeholder a message carries before [`crate::Message::sign`] fills it in.
    /// Never a valid proof for any mesh (the odds of a real MAC landing on it are negligible), so
    /// an unsigned or hand-built message without a credential always fails the receive gate.
    pub(crate) const ZERO: Self = Self([0u8; 32]);

    /// The key this mesh's proofs are computed under: `BLAKE3::derive_key(FRAME_MAC_DOMAIN,
    /// mesh.as_str())`. One-way and domain-separated from [`MeshId::wire_tag`]'s derivation, even
    /// though both start from the same bytes.
    fn key(mesh: &MeshId) -> [u8; 32] {
        blake3::derive_key(FRAME_MAC_DOMAIN, mesh.as_str().as_bytes())
    }

    /// The proof for `canonical` (a message's canonical bytes) under `mesh`'s credential.
    #[must_use]
    pub(crate) fn compute(mesh: &MeshId, canonical: &[u8]) -> Self {
        Self(*blake3::keyed_hash(&Self::key(mesh), canonical).as_bytes())
    }

    /// Whether `canonical` was proved under `mesh`'s credential: recomputes the MAC and compares.
    #[must_use]
    pub fn verify(&self, mesh: &MeshId, canonical: &[u8]) -> bool {
        *self == Self::compute(mesh, canonical)
    }
}

impl fmt::Display for MeshProof {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let hex = encode_lower_hex_32(&self.0);
        formatter.write_str(str::from_utf8(&hex).expect("hex digits are ASCII"))
    }
}

impl Serialize for MeshProof {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let hex = encode_lower_hex_32(&self.0);
        serializer.serialize_str(str::from_utf8(&hex).expect("hex digits are ASCII"))
    }
}

impl<'de> Deserialize<'de> for MeshProof {
    fn deserialize<Decoder>(deserializer: Decoder) -> Result<Self, Decoder::Error>
    where
        Decoder: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        decode_lower_hex_32(&raw)
            .map(Self)
            .ok_or_else(|| Error::custom("malformed mesh proof"))
    }
}

#[cfg(test)]
mod tests {
    use super::{MeshId, MeshProof};

    #[test]
    fn the_same_inputs_always_derive_the_same_proof() {
        let mesh = MeshId::from("a-mesh-id");
        assert_eq!(
            MeshProof::compute(&mesh, b"canonical"),
            MeshProof::compute(&mesh, b"canonical"),
            "the derivation is deterministic"
        );
    }

    #[test]
    fn two_different_meshes_derive_two_different_proofs() {
        let one = MeshId::from("mesh-one");
        let other = MeshId::from("mesh-two");
        assert_ne!(
            MeshProof::compute(&one, b"canonical"),
            MeshProof::compute(&other, b"canonical"),
            "different mesh credentials give different proofs for the same bytes"
        );
    }

    #[test]
    fn two_different_canonical_bytes_derive_two_different_proofs() {
        let mesh = MeshId::from("a-mesh-id");
        assert_ne!(
            MeshProof::compute(&mesh, b"first"),
            MeshProof::compute(&mesh, b"second"),
            "different canonical bytes give different proofs under the same mesh"
        );
    }

    #[test]
    fn a_proof_verifies_only_under_its_own_mesh_and_bytes() {
        let mesh = MeshId::from("a-mesh-id");
        let other = MeshId::from("another-mesh-id");
        let proof = MeshProof::compute(&mesh, b"canonical");
        assert!(
            proof.verify(&mesh, b"canonical"),
            "verifies under its own inputs"
        );
        assert!(
            !proof.verify(&other, b"canonical"),
            "does not verify under a different mesh"
        );
        assert!(
            !proof.verify(&mesh, b"tampered"),
            "does not verify under different bytes"
        );
    }

    #[test]
    fn the_frame_mac_domain_differs_from_the_wire_tag_domain() {
        let mesh = MeshId::from("a-mesh-id");
        assert_ne!(
            &MeshProof::key(&mesh),
            mesh.wire_tag().as_bytes(),
            "the frame-mac key must never coincide with the wire tag"
        );
    }

    #[test]
    fn the_zero_proof_never_verifies() {
        let mesh = MeshId::from("a-mesh-id");
        assert!(
            !MeshProof::ZERO.verify(&mesh, b"anything"),
            "the placeholder is never mistaken for a real proof"
        );
    }
}
