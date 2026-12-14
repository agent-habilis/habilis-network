//! [`MeshTag`] — the one-way, fixed-size stand-in for a [`super::MeshId`] on the wire.
//!
//! A [`super::MeshId`] is the mesh's join credential: its `Base58Check` text decodes to the
//! 32-byte seed, the name, and the config (see `docs/mesh-hash.md`). A `Message` stamped with
//! the raw id would hand that credential to anyone who reads one frame, member or not — the
//! gossip topic is not an access gate, so a peer that only knows the topic id (itself derivable
//! from a mesh id it has never seen) can subscribe and read every frame's `mesh` field. `MeshTag`
//! replaces that field on the wire: it is derived one way from the id, so a frame proves the
//! sender's mesh to another member without disclosing it to anyone else.

use std::{fmt, str};

use serde::de::Error;
use serde::{Deserialize, Deserializer, Serialize};

use crate::identity::{decode_lower_hex_32, encode_lower_hex_32};

use super::MeshId;

/// Domain string for the `MeshId` → `MeshTag` key derivation, via BLAKE3's `derive_key`.
/// Distinct from every topic/seed/rendezvous domain in `crate::crypto::derive` (which hash the
/// mesh's raw seed bytes with SHA-256 under a different domain) and from every other
/// `blake3::derive_key` context in the workspace, so a tag can never coincide with a topic id, a
/// rendezvous key, or another crate's derived key. Versioned: bumping it makes every existing
/// mesh id tag differently, which is a wire-incompatible change.
const WIRE_TAG_DOMAIN: &str = "habilis-network-protocol message mesh wire tag v1";

/// A one-way, fixed-size (32-byte) value that stands in for a [`MeshId`] on the wire. Two
/// different mesh ids derive two different tags (barring a BLAKE3 collision); a tag does not
/// decode back to an id — that is the point. See [`MeshId::wire_tag`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(transparent)]
pub struct MeshTag(#[serde(serialize_with = "serialize_hex")] [u8; 32]);

fn serialize_hex<S: serde::Serializer>(bytes: &[u8; 32], serializer: S) -> Result<S::Ok, S::Error> {
    let hex = encode_lower_hex_32(bytes);
    // `encode_lower_hex_32` only ever writes ASCII hex digits.
    serializer.serialize_str(str::from_utf8(&hex).expect("hex digits are ASCII"))
}

impl MeshTag {
    /// The derivation this type exists for: `BLAKE3::derive_key(WIRE_TAG_DOMAIN, mesh.as_str())`.
    /// One-way (key derivation, not a decodable encoding) and domain-separated from every other
    /// derivation that touches a mesh's bytes.
    #[must_use]
    pub(super) fn derive(mesh: &MeshId) -> Self {
        Self(blake3::derive_key(
            WIRE_TAG_DOMAIN,
            mesh.as_str().as_bytes(),
        ))
    }

    /// The 32 raw bytes, for the canonical signed encoding ([`crate::Message::canonical_bytes`]).
    #[must_use]
    pub(crate) fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Display for MeshTag {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let hex = encode_lower_hex_32(&self.0);
        formatter.write_str(str::from_utf8(&hex).expect("hex digits are ASCII"))
    }
}

impl<'de> Deserialize<'de> for MeshTag {
    fn deserialize<Decoder>(deserializer: Decoder) -> Result<Self, Decoder::Error>
    where
        Decoder: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        decode_lower_hex_32(&raw)
            .map(Self)
            .ok_or_else(|| Error::custom("malformed mesh tag"))
    }
}

impl MeshId {
    /// The one-way [`MeshTag`] this id stamps a wire frame with, instead of the id itself.
    #[must_use]
    pub fn wire_tag(&self) -> MeshTag {
        MeshTag::derive(self)
    }
}

#[cfg(test)]
mod tests {
    use super::{MeshId, MeshTag, decode_lower_hex_32};

    #[test]
    fn the_same_id_always_derives_the_same_tag() {
        let id = MeshId::from("a-mesh-id");
        assert_eq!(
            id.wire_tag(),
            id.wire_tag(),
            "the derivation is deterministic"
        );
    }

    #[test]
    fn two_different_ids_derive_two_different_tags() {
        let one = MeshId::from("mesh-one");
        let other = MeshId::from("mesh-two");
        assert_ne!(
            one.wire_tag(),
            other.wire_tag(),
            "different mesh ids derive different tags"
        );
    }

    #[test]
    fn the_tag_text_never_equals_the_id_text() {
        let id = MeshId::from("a-mesh-id-long-enough-to-not-coincide-with-a-hex-digest-by-chance");
        assert_ne!(
            id.wire_tag().to_string(),
            id.as_str(),
            "the tag must not reproduce the id's text"
        );
    }

    #[test]
    fn the_tag_round_trips_through_its_wire_hex_form() {
        let id = MeshId::from("a-mesh-id");
        let tag = id.wire_tag();
        let hex = tag.to_string();
        let decoded = decode_lower_hex_32(&hex).map(MeshTag);
        assert_eq!(decoded, Some(tag), "the hex form round-trips");
    }
}
