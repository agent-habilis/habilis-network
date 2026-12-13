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

use crate::SymmetricKey;
use crate::identity::{decode_lower_hex_32, encode_lower_hex_32};

use super::MeshId;

/// Domain string for the `MeshId` → frame-MAC key derivation, via BLAKE3's `derive_key`.
/// Distinct from `mesh_tag::WIRE_TAG_DOMAIN` (a different field, a different purpose) and
/// from every other `blake3::derive_key` context in the workspace, so this key can never coincide
/// with the wire tag or with another crate's derived key. Versioned: bumping it makes every
/// existing mesh id key differently, which is a wire-incompatible change.
const FRAME_MAC_DOMAIN: &str = "habilis-network-protocol message mesh frame mac v1";

/// Domain string for a unicast connection's own proof at connect (review round 2, R2): under the
/// same key [`MeshProof::key`] derives, but over different bytes (the two endpoints' ids, not a
/// frame's canonical bytes), so a connection proof and a frame proof under the same key can never
/// read as each other.
const CONNECTION_PROOF_DOMAIN: &[u8] = b"habilis-network-protocol unicast connection mac v1";

/// Label [`FrameMacKey::derive`] derives under, via [`SymmetricKey::derive`]. Domain-separated
/// from the other per-channel keys a mesh's raw credential also derives (the state/meta doc
/// keys, the broadcast chat key): review round 2, R4 found the id's text alone, which a
/// directory listing publishes, must not be enough to build a proof the receive gate accepts.
const FRAME_MAC_KEY_LABEL: &[u8] = b"frame-mac";

/// The one key a frame is signed with ([`crate::Message::sign`]) and a unicast connection is
/// proved with (`connection_proof_check`, `connection_proof_sender` in `habilis-network`),
/// derived once from a password mesh's raw credential by [`Self::derive`] — the only way to make
/// one. A distinct type from [`SymmetricKey`], not a type alias: review round 3, F1 found the
/// acceptor's own connection check built with the *raw* mesh key while every dialer signed and
/// proved with the *derived* one, so the two sides never matched and no connection of a password
/// mesh ever promoted; with this type, passing a raw `SymmetricKey` where a frame-MAC key
/// belongs is a compile error, not a silent key mismatch discovered only once two endpoints
/// actually try to talk (review round 4, G2). `None` (no `FrameMacKey` at all) is still how a
/// mesh with no password is represented everywhere this type is used.
#[derive(Clone)]
pub struct FrameMacKey(SymmetricKey);

impl FrameMacKey {
    /// Derive this mesh's frame-MAC key from its raw credential. The one, and only, production
    /// path to a `FrameMacKey`: every caller that needs one (the daemon's own
    /// `EventLoopState::derive_frame_mac_key`, and any test that wants to prove a password
    /// mesh's connection or frame actually promotes) goes through this, so the key the acceptor
    /// checks against and the key every dialer signs and proves with can never drift apart.
    #[must_use]
    pub fn derive(mesh_key: &SymmetricKey) -> Self {
        Self(mesh_key.derive(FRAME_MAC_KEY_LABEL))
    }
}

impl fmt::Debug for FrameMacKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("FrameMacKey(***)")
    }
}

/// A 32-byte keyed MAC over a message's canonical bytes, proving the author knows the mesh
/// credential (the [`MeshId`]) — not just an overheard [`super::MeshTag`]. No production
/// comparison uses `PartialEq` (review round 2, R8): [`Self::verify`] and
/// [`Self::verify_connection_proof`] both go through [`crate::ct_eq`] instead, so a derived
/// `==` is kept for tests only, where it is never a side channel.
#[derive(Debug, Clone, Copy)]
#[cfg_attr(test, derive(PartialEq, Eq))]
pub struct MeshProof([u8; 32]);

impl MeshProof {
    /// The all-zero placeholder a message carries before [`crate::Message::sign`] fills it in.
    /// Never a valid proof for any mesh (the odds of a real MAC landing on it are negligible), so
    /// an unsigned or hand-built message without a credential always fails the receive gate.
    pub(crate) const ZERO: Self = Self([0u8; 32]);

    /// The key this mesh's proofs are computed under. With no `secret` (a mesh with no
    /// password): `BLAKE3::derive_key(FRAME_MAC_DOMAIN, mesh.as_str())`, one-way and
    /// domain-separated from [`MeshId::wire_tag`]'s derivation, even though both start from the
    /// same bytes. With a `secret` (a password mesh's own per-channel frame-MAC key, review
    /// round 2, R4): `BLAKE3::keyed_hash(secret, mesh.as_str())` — a holder of the mesh id's
    /// text alone (a directory listing publishes it, see `directory::listing`) cannot derive
    /// this key without the password that gives `secret`, unlike the id-only derivation above.
    fn key(mesh: &MeshId, secret: Option<&FrameMacKey>) -> [u8; 32] {
        match secret {
            Some(secret) => {
                *blake3::keyed_hash(secret.0.as_bytes(), mesh.as_str().as_bytes()).as_bytes()
            }
            None => blake3::derive_key(FRAME_MAC_DOMAIN, mesh.as_str().as_bytes()),
        }
    }

    /// The proof for `canonical` (a message's canonical bytes) under `mesh`'s credential, and
    /// `secret` when `mesh` is a password mesh (its own per-channel frame-MAC key, review round
    /// 2, R4).
    #[must_use]
    pub(crate) fn compute(mesh: &MeshId, secret: Option<&FrameMacKey>, canonical: &[u8]) -> Self {
        Self(*blake3::keyed_hash(&Self::key(mesh, secret), canonical).as_bytes())
    }

    /// Whether `canonical` was proved under `mesh`'s credential (and `secret`, for a password
    /// mesh): recomputes the MAC and compares in constant time (review round 2, R8) — a
    /// side-channel on this compare would let an attacker learn a valid proof one byte at a
    /// time, the same reasoning as [`Self::verify_connection_proof`].
    #[must_use]
    pub fn verify(&self, mesh: &MeshId, secret: Option<&FrameMacKey>, canonical: &[u8]) -> bool {
        crate::ct_eq(&self.0, &Self::compute(mesh, secret, canonical).0)
    }

    /// The proof a unicast connection's dialer sends before any frame, to promote the connection
    /// itself rather than one frame on it (review round 2, R2): a keyed MAC, under the same key a
    /// frame's own proof uses, over `CONNECTION_PROOF_DOMAIN`, `dialer`'s endpoint id, and
    /// `acceptor`'s endpoint id — each a fixed 32 bytes, so the concatenation has one reading.
    /// QUIC's own handshake ties an accepted connection to the peer id it authenticates on both
    /// sides, so the acceptor always recomputes this against the dialer and acceptor ids *of that
    /// connection*: a value captured from a connection dialed by one endpoint does not verify
    /// replayed on a connection dialed by another, and a value an endpoint sends itself gives it
    /// nothing new to replay.
    #[must_use]
    pub fn connection_proof(
        mesh: &MeshId,
        secret: Option<&FrameMacKey>,
        dialer: &[u8; 32],
        acceptor: &[u8; 32],
    ) -> [u8; 32] {
        let mut message = Vec::with_capacity(CONNECTION_PROOF_DOMAIN.len() + 64);
        message.extend_from_slice(CONNECTION_PROOF_DOMAIN);
        message.extend_from_slice(dialer);
        message.extend_from_slice(acceptor);
        *blake3::keyed_hash(&Self::key(mesh, secret), &message).as_bytes()
    }

    /// Whether `candidate` is `dialer`'s [`Self::connection_proof`] to `acceptor` under `mesh`'s
    /// credential. Constant-time: a side channel on this compare would let an attacker learn a
    /// valid proof one byte at a time.
    #[must_use]
    pub fn verify_connection_proof(
        mesh: &MeshId,
        secret: Option<&FrameMacKey>,
        dialer: &[u8; 32],
        acceptor: &[u8; 32],
        candidate: &[u8; 32],
    ) -> bool {
        crate::ct_eq(
            &Self::connection_proof(mesh, secret, dialer, acceptor),
            candidate,
        )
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
    use super::{FrameMacKey, MeshId, MeshProof};
    use crate::SymmetricKey;

    #[test]
    fn the_same_inputs_always_derive_the_same_proof() {
        let mesh = MeshId::from("a-mesh-id");
        assert_eq!(
            MeshProof::compute(&mesh, None, b"canonical"),
            MeshProof::compute(&mesh, None, b"canonical"),
            "the derivation is deterministic"
        );
    }

    #[test]
    fn two_different_meshes_derive_two_different_proofs() {
        let one = MeshId::from("mesh-one");
        let other = MeshId::from("mesh-two");
        assert_ne!(
            MeshProof::compute(&one, None, b"canonical"),
            MeshProof::compute(&other, None, b"canonical"),
            "different mesh credentials give different proofs for the same bytes"
        );
    }

    #[test]
    fn two_different_canonical_bytes_derive_two_different_proofs() {
        let mesh = MeshId::from("a-mesh-id");
        assert_ne!(
            MeshProof::compute(&mesh, None, b"first"),
            MeshProof::compute(&mesh, None, b"second"),
            "different canonical bytes give different proofs under the same mesh"
        );
    }

    #[test]
    fn a_proof_verifies_only_under_its_own_mesh_and_bytes() {
        let mesh = MeshId::from("a-mesh-id");
        let other = MeshId::from("another-mesh-id");
        let proof = MeshProof::compute(&mesh, None, b"canonical");
        assert!(
            proof.verify(&mesh, None, b"canonical"),
            "verifies under its own inputs"
        );
        assert!(
            !proof.verify(&other, None, b"canonical"),
            "does not verify under a different mesh"
        );
        assert!(
            !proof.verify(&mesh, None, b"tampered"),
            "does not verify under different bytes"
        );
    }

    #[test]
    fn the_frame_mac_domain_differs_from_the_wire_tag_domain() {
        let mesh = MeshId::from("a-mesh-id");
        assert_ne!(
            &MeshProof::key(&mesh, None),
            mesh.wire_tag().as_bytes(),
            "the frame-mac key must never coincide with the wire tag"
        );
    }

    #[test]
    fn the_zero_proof_never_verifies() {
        let mesh = MeshId::from("a-mesh-id");
        assert!(
            !MeshProof::ZERO.verify(&mesh, None, b"anything"),
            "the placeholder is never mistaken for a real proof"
        );
    }

    /// Review round 2, R4: a proof computed with no secret (the id's text alone, what a
    /// directory listing publishes) must not verify under a secret — the whole point of giving
    /// a password mesh its own secret-keyed proof.
    #[test]
    fn a_proof_with_no_secret_does_not_verify_under_a_secret() {
        let mesh = MeshId::from("a-password-mesh");
        let secret = FrameMacKey::derive(&SymmetricKey::from([9u8; 32]));
        let proof = MeshProof::compute(&mesh, None, b"canonical");
        assert!(
            !proof.verify(&mesh, Some(&secret), b"canonical"),
            "a proof built from the mesh id alone verified under a secret the id alone does \
             not give"
        );
    }

    /// Review round 2, R4: 2 different secrets under the same mesh id give 2 different proofs,
    /// so knowing the id is not enough to forge a password mesh's own proof.
    #[test]
    fn two_different_secrets_derive_two_different_proofs_under_the_same_mesh() {
        let mesh = MeshId::from("a-password-mesh");
        let one = FrameMacKey::derive(&SymmetricKey::from([1u8; 32]));
        let other = FrameMacKey::derive(&SymmetricKey::from([2u8; 32]));
        assert_ne!(
            MeshProof::compute(&mesh, Some(&one), b"canonical"),
            MeshProof::compute(&mesh, Some(&other), b"canonical"),
            "different secrets under the same mesh id give different proofs"
        );
    }

    /// Review round 2, R2: a connection proof verifies only for the exact dialer and acceptor
    /// pair it was built for, so a value captured on one connection does not verify replayed on
    /// another, whichever end changes.
    #[test]
    fn a_connection_proof_verifies_only_for_its_own_dialer_and_acceptor() {
        let mesh = MeshId::from("a-mesh-id");
        let dialer = [1u8; 32];
        let acceptor = [2u8; 32];
        let other = [3u8; 32];
        let proof = MeshProof::connection_proof(&mesh, None, &dialer, &acceptor);
        assert!(
            MeshProof::verify_connection_proof(&mesh, None, &dialer, &acceptor, &proof),
            "verifies for the dialer and acceptor it was built for"
        );
        assert!(
            !MeshProof::verify_connection_proof(&mesh, None, &other, &acceptor, &proof),
            "does not verify replayed from a different dialer"
        );
        assert!(
            !MeshProof::verify_connection_proof(&mesh, None, &dialer, &other, &proof),
            "does not verify replayed to a different acceptor"
        );
    }

    /// Review round 2, R2: a connection proof and a frame proof, even under the same key and the
    /// same bytes length, never coincide — the two domains must never collide.
    #[test]
    fn a_connection_proof_differs_from_a_frame_proof_of_the_same_bytes() {
        let mesh = MeshId::from("a-mesh-id");
        let dialer = [1u8; 32];
        let acceptor = [2u8; 32];
        let mut canonical = Vec::new();
        canonical.extend_from_slice(&dialer);
        canonical.extend_from_slice(&acceptor);
        assert_ne!(
            MeshProof::connection_proof(&mesh, None, &dialer, &acceptor),
            MeshProof::compute(&mesh, None, &canonical).0,
            "a connection proof must never read as a frame proof of the same bytes"
        );
    }
}
