//! Per-peer **identity**: the Ed25519 keypair that authenticates
//! every message this member authors.
//!
//! Distinct from the two other keys in the system: the transport
//! `EndpointId` (authenticates the *connection*) and the seed-derived
//! rendezvous key (shared by every member — see [`super::crypto`]). This
//! is the first **per-author** credential.
//!
//! The public key is the durable identity; the [`crate::Nickname`] is a display
//! label bound to it trust-on-first-use by the receiver.
//!
//! The key is currently **in-process / ephemeral** — minted once per
//! `create`/`join` and held in memory for the process lifetime. A process
//! restart therefore mints a *new* key, so under the same nickname it is
//! seen as a new identity (peers that pinned the old key flag it). Stable
//! cross-restart identity (on-disk persistence) is a documented follow-up;
//! see the protocol docs.

use std::fmt;

use anyhow::Result;
use iroh_base::{PublicKey, SecretKey, Signature};
use rand::RngCore;
use sha2::Sha256;

use habilis_network_util::js_number::JsUint;

use crate::{AuthorKey, DedupKey, SymmetricKey};

/// A per-peer signing identity — just the secret key. The nickname
/// it speaks under is carried by the message `author` field and bound to
/// this key trust-on-first-use by receivers, so it is not stored here.
///
/// # Examples
///
/// A fresh identity has a public key, and the key encodes to 64 hex characters.
///
/// ```
/// use habilis_network_protocol::identity::{Identity, encode_pubkey};
///
/// let identity = Identity::generate();
/// let text = encode_pubkey(&identity.public());
/// assert_eq!(text.len(), 64);
/// ```
#[derive(Debug, Clone)]
pub struct Identity {
    secret: SecretKey,
}

impl Identity {
    /// Mint a fresh random identity. `SecretKey::from_bytes` is infallible
    /// — any 32 bytes is a valid Ed25519 secret.
    #[must_use]
    pub fn generate() -> Self {
        let mut bytes = [0u8; 32];
        rand::rng().fill_bytes(&mut bytes);
        Identity {
            secret: SecretKey::from_bytes(&bytes),
        }
    }

    /// The 32-byte seed of this identity, for the state file. It is secret: it never goes on the wire.
    #[must_use]
    pub fn seed(&self) -> zeroize::Zeroizing<[u8; 32]> {
        zeroize::Zeroizing::new(self.secret.to_bytes())
    }

    /// The identity a seed names (see [`Identity::seed`]).
    #[must_use]
    pub fn from_seed(seed: &[u8; 32]) -> Self {
        Identity {
            secret: SecretKey::from_bytes(seed),
        }
    }

    /// The member identity of this node on `mesh`: the identity that the seed names, derived with the mesh id.
    /// A node keeps one seed in its state file, and it shows another member key on each mesh, so no two
    /// meshes are linked by the key. The key of the seed itself is never shown. The mesh id is hashed as
    /// input and not given as the label of `SymmetricKey::derive`, whose label is 255 bytes at most.
    ///
    /// # Panics
    /// If `mesh` is longer than `u32::MAX` bytes: a mesh id is far below it.
    #[must_use]
    pub fn for_mesh(&self, mesh: &str) -> Self {
        use sha2::Digest as _;
        let seed = self.seed();
        let length = u32::try_from(mesh.len()).expect("a mesh id is short");
        let mut hasher = Sha256::new();
        hasher.update(MEMBER_KEY_LABEL);
        hasher.update(length.to_be_bytes());
        hasher.update(mesh.as_bytes());
        hasher.update(seed.as_slice());
        let mut derived = zeroize::Zeroizing::new([0u8; 32]);
        derived.copy_from_slice(&hasher.finalize());
        Self::from_seed(&derived)
    }

    /// A fixed identity for the golden tests of the wire form.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn fixed_secret(bytes: [u8; 32]) -> Self {
        Identity {
            secret: SecretKey::from_bytes(&bytes),
        }
    }

    /// The public half of the key.
    #[must_use]
    pub fn public(&self) -> PublicKey {
        self.secret.public()
    }

    /// The public key as the author key of a message: what [`Message::sign`] puts in the
    /// message, and what a peer reads back from `Message::author_key`.
    ///
    /// [`Message::sign`]: crate::Message::sign
    #[must_use]
    pub fn author_key(&self) -> AuthorKey {
        AuthorKey::from(*self.public().as_bytes())
    }

    /// Sign `bytes` (the message's canonical bytes) with our secret.
    #[must_use]
    pub(crate) fn sign(&self, bytes: &[u8]) -> Signature {
        self.secret.sign(bytes)
    }

    /// Our static X25519 secret for sealing/unsealing directed frames, derived
    /// deterministically from the Ed25519 identity seed under a distinct label —
    /// so the signing key and the encryption key never coincide (no key reuse).
    #[must_use]
    pub fn seal_secret(&self) -> x25519_dalek::StaticSecret {
        // Two bare arrays on the stack are not wiped, and we do not control either: the one that
        // iroh's `to_bytes()` returns, and the one that `StaticSecret::from` takes by value below.
        // Between them the bytes sit in a buffer that wipes itself on drop.
        let identity_seed = SymmetricKey::from(zeroize::Zeroizing::new(self.secret.to_bytes()));
        x25519_dalek::StaticSecret::from(*identity_seed.derive(SEAL_ENC_LABEL).as_bytes())
    }

    /// The X25519 public key peers seal to us with — published in our card.
    #[must_use]
    pub fn seal_public(&self) -> x25519_dalek::PublicKey {
        x25519_dalek::PublicKey::from(&self.seal_secret())
    }
}

impl From<&[u8; 32]> for Identity {
    fn from(seed: &[u8; 32]) -> Self {
        Self::from_seed(seed)
    }
}

/// An identity's proof that a session (its session key) speaks as a nickname on a mesh, for a run.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct IdentityProof {
    /// The identity key that signed the proof.
    pub identity: PublicKey,
    /// The run counter of the session. A newer run of an identity supersedes the older ones.
    pub run: JsUint,
    /// The identity's signature over the session, nickname, mesh and run.
    pub signature: Signature,
}

impl IdentityProof {
    /// The longest wire text of a proof: 64 hex digits of key, 16 digits of run (a run is at most
    /// 2^53 - 1), 128 of signature, and 2 separators. A body longer than this is not a proof.
    pub const MAX_TEXT_LEN: usize = 64 + 16 + 128 + 2;

    /// The wire text of the proof, as `<identity hex>:<run>:<signature hex>`.
    #[must_use]
    pub fn encode(&self) -> String {
        format!(
            "{}:{}:{}",
            to_hex(self.identity.as_bytes()),
            self.run,
            to_hex(&self.signature.to_bytes())
        )
    }

    /// Parse the wire text of a proof. A wrong shape, length or digit gives `None`, and so does a text that is
    /// not the canonical one of the proof it names (a run with a sign or a leading zero, capitals in the hex).
    #[must_use]
    pub fn decode(text: &str) -> Option<Self> {
        if text.len() > Self::MAX_TEXT_LEN {
            return None;
        }
        let mut parts = text.split(':');
        let (identity, run, signature) = (parts.next()?, parts.next()?, parts.next()?);
        if parts.next().is_some() {
            return None;
        }
        let identity: [u8; 32] = parse_hex(identity).ok()?.try_into().ok()?;
        let identity = PublicKey::from_bytes(&identity).ok()?;
        let run: u64 = run.parse().ok()?;
        // The run is a number that a `JavaScript` reader of the proof text holds exactly (the digits go into a script as a number): above
        // 2^53 - 1 it is no run that a node made, and a `JsUint` cannot hold one.
        let run = JsUint::new(run)?;
        let signature = decode_sig(signature).ok()?;
        let proof = Self {
            identity,
            run,
            signature,
        };
        // One proof has one text: a run that reads `+5` or `007`, or a key in capitals, is another text of the
        // same proof, and the text that comes back is the one that was sent.
        (proof.encode() == text).then_some(proof)
    }
}

/// What the identity signs: a domain label, then the session key, the nickname and the mesh, each string
/// behind its length (4 bytes, big endian), then the run. A string with a zero byte in it cannot move a
/// field boundary, so no two different claims share bytes.
///
/// # Panics
/// If a string is longer than `u32::MAX` bytes: a nickname and a mesh id are far below it.
fn proof_bytes(session: &AuthorKey, nickname: &str, mesh: &str, run: JsUint) -> Vec<u8> {
    claim_bytes(session, nickname.as_bytes(), mesh.as_bytes(), run.get())
}

/// [`proof_bytes`] on the bytes of the two strings.
fn claim_bytes(session: &AuthorKey, nickname: &[u8], mesh: &[u8], run: u64) -> Vec<u8> {
    const LABEL: &[u8] = b"habilis-mesh/identity-proof/v2";
    let mut bytes = Vec::new();
    bytes.extend_from_slice(LABEL);
    bytes.extend_from_slice(session.as_bytes());
    for text in [nickname, mesh] {
        let length = u32::try_from(text.len()).expect("a nickname and a mesh id are short");
        bytes.extend_from_slice(&length.to_be_bytes());
        bytes.extend_from_slice(text);
    }
    bytes.extend_from_slice(&run.to_be_bytes());
    bytes
}

impl Identity {
    /// Prove that `session` speaks as `nickname` on `mesh`, in run `run`.
    ///
    /// # Panics
    /// If `nickname` or `mesh` is longer than `u32::MAX` bytes: a nickname and a mesh id are far below it.
    #[must_use]
    pub fn prove(
        &self,
        session: &AuthorKey,
        nickname: &str,
        mesh: &str,
        run: JsUint,
    ) -> IdentityProof {
        IdentityProof {
            identity: self.public(),
            run,
            signature: self.sign(&proof_bytes(session, nickname, mesh, run)),
        }
    }
}

/// Whether `proof` is the identity's proof of `session` as `nickname` on `mesh`, for its run.
///
/// # Panics
/// If `nickname` or `mesh` is longer than `u32::MAX` bytes: a nickname and a mesh id are far below it.
#[must_use]
pub fn verify_proof(
    proof: &IdentityProof,
    session: &AuthorKey,
    nickname: &str,
    mesh: &str,
) -> bool {
    verify(
        &proof.identity,
        &proof_bytes(session, nickname, mesh, proof.run),
        &proof.signature,
    )
}

/// Domain label of the member key of a mesh (see [`Identity::for_mesh`]), distinct from every other label of
/// the identity.
const MEMBER_KEY_LABEL: &[u8] = b"habilis-mesh/member-key/v1";

/// KDF label deriving the X25519 encryption key from the Ed25519 identity seed —
/// distinct from every other `derive_secret` label so the keys stay independent.
const SEAL_ENC_LABEL: &[u8] = b"habilis-mesh/x25519-enc/v1";

/// Verify `signature` over `bytes` against `pubkey`. A malformed or
/// non-matching signature returns `false` (never panics).
#[must_use]
pub(crate) fn verify(pubkey: &PublicKey, bytes: &[u8], signature: &Signature) -> bool {
    pubkey.verify(bytes, signature).is_ok()
}

/// A 16-byte dedup key binding an author's public key to a
/// message id: `SHA-256(pubkey ‖ id)[..16]`. Dedup keys on
/// this, not the bare id, so a peer that signs its own message under a
/// **victim's** id produces a different key — it can no longer suppress the
/// victim's genuine message (they hash apart).
/// 16 bytes keeps the key short; binding the pubkey (not
/// the content) preserves the fresh-id re-announce path (a new id ⇒ a new
/// key ⇒ not falsely deduped).
#[must_use]
pub(crate) fn dedup_key16(author: Option<&AuthorKey>, id_bytes: &[u8; 16]) -> DedupKey {
    use sha2::Digest;
    let mut hasher = Sha256::new();
    // The hex text of the key, as the signed bytes carry it; nothing for an unsigned message.
    if let Some(author) = author {
        hasher.update(author.hex());
    }
    hasher.update(id_bytes);
    let digest = hasher.finalize();
    let mut key = [0u8; 16];
    key.copy_from_slice(&digest[..16]);
    DedupKey::from(key)
}

// ── wire encoding ──────────────────────────────────────────────────────
//
// Public keys (32 bytes) and signatures (64 bytes) travel as lowercase
// hex strings in the JSON envelope, so the `--output json` wire stays
// inspectable and does not depend on iroh's serde representation.

/// The public key as lowercase hex, 64 characters.
///
/// # Examples
///
/// ```
/// use habilis_network_protocol::identity::{Identity, encode_pubkey};
///
/// let identity = Identity::generate();
/// assert_eq!(encode_pubkey(&identity.public()).len(), 64);
/// ```
#[must_use]
pub fn encode_pubkey(pubkey: &PublicKey) -> String {
    to_hex(pubkey.as_bytes())
}

/// Parse a hex Ed25519 signature (64 bytes) from the wire.
pub(crate) fn decode_sig(hex: &str) -> Result<Signature> {
    let bytes: [u8; 64] = parse_hex(hex)?
        .try_into()
        .map_err(|_| anyhow::anyhow!("signature must be 64 bytes"))?;
    Ok(Signature::from_bytes(&bytes))
}

/// Lowercase hex of `bytes`, the spelling the wire uses for keys and signatures.
///
/// # Examples
///
/// ```
/// use habilis_network_protocol::identity::encode_hex;
///
/// assert_eq!(encode_hex(&[0x0a, 0xff]), "0aff");
/// ```
#[must_use]
pub fn encode_hex(bytes: &[u8]) -> String {
    to_hex(bytes)
}

/// Write `bytes` into `formatter` as lowercase hex, so that a `Display` for a byte-array newtype is
/// one call.
///
/// # Errors
/// The formatter fails.
///
/// # Examples
///
/// A caller writes the hex of bytes into any formatter, such as a Display impl.
///
/// ```
/// use std::fmt;
///
/// use habilis_network_protocol::identity::write_hex;
///
/// struct Hex<'bytes>(&'bytes [u8]);
///
/// impl fmt::Display for Hex<'_> {
///     fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
///         write_hex(formatter, self.0)
///     }
/// }
///
/// assert_eq!(Hex(&[0x0a, 0xff]).to_string(), "0aff");
/// ```
pub fn write_hex(formatter: &mut fmt::Formatter<'_>, bytes: &[u8]) -> fmt::Result {
    for byte in bytes {
        write!(formatter, "{byte:02x}")?;
    }
    Ok(())
}

/// The 32 bytes of a 64-character lowercase hex string, the one spelling the wire carries for a
/// key or a hash. `None` for any other length, an uppercase digit, or a non-hex character.
pub(crate) fn decode_lower_hex_32(hex: &str) -> Option<[u8; 32]> {
    decode_lower_hex_bytes(hex.as_bytes())
}

/// [`decode_lower_hex_32`] on the bytes of the text.
fn decode_lower_hex_bytes(hex: &[u8]) -> Option<[u8; 32]> {
    if hex.len() != 64 {
        return None;
    }
    let digit = |byte: u8| match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    };
    let mut bytes = [0u8; 32];
    let (pairs, _): (&[[u8; 2]], &[u8]) = hex.as_chunks();
    for (byte, pair) in bytes.iter_mut().zip(pairs) {
        *byte = (digit(pair[0])? << 4) | digit(pair[1])?;
    }
    Some(bytes)
}

/// The 64 ASCII bytes of the lowercase hex of `bytes`, on the stack.
pub(crate) fn encode_lower_hex_32(bytes: &[u8; 32]) -> [u8; 64] {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut text = [0u8; 64];
    let (pairs, _): (&mut [[u8; 2]], &mut [u8]) = text.as_chunks_mut();
    for (pair, byte) in pairs.iter_mut().zip(bytes) {
        pair[0] = DIGITS[usize::from(byte >> 4)];
        pair[1] = DIGITS[usize::from(byte & 0x0f)];
    }
    text
}

/// The bytes of a hex string, either case; `None` for odd length or a non-hex
/// digit.
///
/// # Examples
///
/// A text that is not hex decodes to None.
///
/// ```
/// use habilis_network_protocol::identity::decode_hex;
///
/// assert_eq!(decode_hex("0aff"), Some(vec![0x0a, 0xff]));
/// assert_eq!(decode_hex("zz"), None);
/// ```
#[must_use]
pub fn decode_hex(hex: &str) -> Option<Vec<u8>> {
    parse_hex(hex).ok()
}

fn to_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(char::from_digit(u32::from(byte >> 4), 16).expect("nibble < 16"));
        out.push(char::from_digit(u32::from(byte & 0x0f), 16).expect("nibble < 16"));
    }
    out
}

fn parse_hex(hex: &str) -> Result<Vec<u8>> {
    // Operate on raw bytes, not `&str` slices: an attacker-controlled
    // `pubkey`/`sig` is arbitrary UTF-8, and byte-indexing a `&str`
    // (`&hex[i..i+2]`) panics if `i` lands inside a multibyte char. Decoding
    // each ASCII nibble from bytes is panic-free — any non-hex byte (including
    // a continuation byte) is a graceful `Err`.
    let bytes = hex.as_bytes();
    if !bytes.len().is_multiple_of(2) {
        anyhow::bail!("hex string has odd length");
    }
    let (pairs, _): (&[[u8; 2]], &[u8]) = bytes.as_chunks();
    pairs
        .iter()
        .map(|pair| Ok((hex_nibble(pair[0])? << 4) | hex_nibble(pair[1])?))
        .collect()
}

/// Decode one lowercase/uppercase ASCII hex digit byte to its 0..=15 value.
fn hex_nibble(byte: u8) -> Result<u8> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => anyhow::bail!("invalid hex digit"),
    }
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod wire_vectors;

/// The text of an identity proof as a fuzz target.
#[cfg(test)]
mod fuzz {
    use std::path::Path;
    use std::{fs, str};

    use super::{AuthorKey, IdentityProof, verify_proof};

    /// The property of a proof text, for any bytes: it decodes, or is refused; a text that decodes is the one text of its proof (a run with a sign or a
    /// leading zero, or a key in capitals, is refused), is within the cap, and a decoded proof is verified against a fixed claim without a panic.
    fn check_proof_text(bytes: &[u8]) {
        let Ok(text) = str::from_utf8(bytes) else {
            return;
        };
        if let Some(proof) = IdentityProof::decode(text) {
            assert_eq!(
                proof.encode(),
                text,
                "a text that decodes is the text of its proof"
            );
            assert!(text.len() <= IdentityProof::MAX_TEXT_LEN, "within the cap");
            let session = AuthorKey::from([7u8; 32]);
            let _ = verify_proof(&proof, &session, "alice", "mesh");
        }
    }

    /// Any bytes, under the engine. Under `cargo test` this replays the checked-in corpus and crashes and runs no random input.
    #[test]
    fn proof_text_holds_for_any_bytes() {
        bolero::check!()
            .with_iterations(0)
            .for_each(|bytes: &[u8]| check_proof_text(bytes));
    }

    /// The golden vector is the seed, with the canonicity gaps of the text as the cases around it: a sign, a leading zero and capitals.
    #[test]
    fn proof_text_holds_for_the_golden_vector_and_its_neighbours() {
        let _guard = ::habilis_network_test_tracing::init();
        let path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("wire-vectors/identity-proof-v2-text.txt");
        let text = fs::read_to_string(path).expect("the fixture reads");
        let text = text.trim_end();
        check_proof_text(text.as_bytes());
        assert!(
            IdentityProof::decode(text).is_some(),
            "the fixture is a proof"
        );
        let parts: Vec<&str> = text.split(':').collect();
        let signed = format!("{}:+{}:{}", parts[0], parts[1], parts[2]);
        let padded = format!("{}:0{}:{}", parts[0], parts[1], parts[2]);
        let capitals = format!("{}:{}:{}", parts[0].to_uppercase(), parts[1], parts[2]);
        for other in [signed, padded, capitals] {
            check_proof_text(other.as_bytes());
            assert!(
                IdentityProof::decode(&other).is_none(),
                "{other}: a second text of the same proof is refused (F1)"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    /// A proof goes to the wire text and back, and bad text is refused.
    #[test]
    fn a_proof_round_trips_through_its_wire_text() {
        let identity = Identity::generate();
        let session = AuthorKey::from([7u8; 32]);
        let proof = identity.prove(&session, "alice", "mesh", JsUint::from(12));
        let text = proof.encode();
        assert!(
            text.len() <= super::IdentityProof::MAX_TEXT_LEN,
            "the text stays in its cap"
        );
        let back = super::IdentityProof::decode(&text).expect("the text parses");
        assert!(
            super::verify_proof(&back, &session, "alice", "mesh"),
            "the parsed proof verifies"
        );
        assert_eq!(back.run, JsUint::from(12), "the run survives");
        for bad in [
            "",
            "x",
            "a:b:c",
            &text[..text.len() - 2],
            &format!("{text}00"),
        ] {
            assert!(
                super::IdentityProof::decode(bad).is_none(),
                "refused: {bad:?}"
            );
        }
    }

    /// The hex of a key or a signature in a roster reads in either case, digit by digit, and a byte that is no digit is
    /// refused, whatever its place.
    #[test]
    fn hex_reads_both_cases_and_refuses_what_is_no_digit() {
        assert_eq!(
            super::parse_hex("00afAF9fFa").expect("digits of both cases"),
            vec![0x00, 0xaf, 0xaf, 0x9f, 0xfa],
            "each digit keeps its value"
        );
        for bad in ["g0", "0g", "0G", "@0", "`0", "/0", ":0", "abc"] {
            assert!(super::parse_hex(bad).is_err(), "refused: {bad:?}");
        }
    }

    /// The longest text of a proof is the one of the largest run, and the cap is its length: the cap is no shorter than
    /// a real text, which a proof of the largest run decodes from, and a text one digit longer is refused.
    #[test]
    fn the_cap_of_the_text_is_the_length_of_the_longest_proof() {
        let identity = Identity::generate();
        let session = AuthorKey::from([7u8; 32]);
        let proof = identity.prove(&session, "alice", "mesh", JsUint::MAX);
        let text = proof.encode();

        assert_eq!(super::IdentityProof::MAX_TEXT_LEN, 210, "64 + 16 + 128 + 2");
        assert_eq!(
            text.len(),
            super::IdentityProof::MAX_TEXT_LEN,
            "the longest text"
        );
        let back = super::IdentityProof::decode(&text).expect("the text of the largest run parses");
        assert_eq!(back.run, JsUint::MAX, "the run survives");
        assert!(
            super::IdentityProof::decode(&format!("{text}0")).is_none(),
            "one digit more is refused"
        );
    }

    /// The run of a proof is a `JsUint`: the writer cannot make one above 2^53 - 1, and the reader refuses a text that holds one.
    #[test]
    fn a_run_is_at_most_the_bound_in_a_proof_and_a_text_above_it_is_no_proof() {
        let _guard = ::habilis_network_test_tracing::init();
        let identity = Identity::from_seed(&[5; 32]);
        let session = AuthorKey::from([6; 32]);
        for run in [1, MAX_SAFE_INTEGER - 1, MAX_SAFE_INTEGER] {
            let run = JsUint::new(run).expect("a run within the bound");
            let proof = identity.prove(&session, "alice", "mesh", run);

            let read =
                super::IdentityProof::decode(&proof.encode()).expect("a written proof reads");
            assert_eq!(read.run, run, "the run survives");
        }
        let saturated = JsUint::saturating(u64::MAX);
        assert_eq!(
            saturated.get(),
            MAX_SAFE_INTEGER,
            "a counter at the end of u64 is the bound"
        );

        let at_bound = identity.prove(&session, "alice", "mesh", saturated);
        let text = at_bound.encode();
        let above = text.replacen(
            &MAX_SAFE_INTEGER.to_string(),
            &(MAX_SAFE_INTEGER + 1).to_string(),
            1,
        );
        assert_ne!(above, text, "the text names the run");
        assert!(
            super::IdentityProof::decode(&above).is_none(),
            "a run above the bound is no proof"
        );
    }

    /// One proof has one text: a run with a plus sign or a leading zero, and a key or a signature in capitals,
    /// parsed to the same proof as the canonical text, so two texts named one proof.
    #[test]
    fn a_proof_has_one_text() {
        let identity = Identity::generate();
        let session = AuthorKey::from([7u8; 32]);
        let proof = identity.prove(&session, "alice", "mesh", JsUint::from(5));
        let text = proof.encode();
        let parts: Vec<&str> = text.split(':').collect();
        let (key, run, signature) = (parts[0], parts[1], parts[2]);
        assert_eq!(run, "5", "the run of the proof is five");
        let variants = [
            format!("{key}:+5:{signature}"),
            format!("{key}:05:{signature}"),
            format!("{key}:005:{signature}"),
            format!("{}:{run}:{signature}", key.to_uppercase()),
            format!("{key}:{run}:{}", signature.to_uppercase()),
        ];
        for variant in variants {
            assert!(
                super::IdentityProof::decode(&variant).is_none(),
                "another text of the same proof is refused: {variant}"
            );
        }
        assert!(
            super::IdentityProof::decode(&text).is_some(),
            "the canonical text is read"
        );
    }

    /// A proof names the session, the nickname, the mesh and the run: any other value fails.
    #[test]
    fn a_proof_binds_the_session_nickname_mesh_and_run() {
        let identity = Identity::generate();
        let session = AuthorKey::from([7u8; 32]);
        let proof = identity.prove(&session, "alice", "mesh", JsUint::from(3));
        assert!(
            super::verify_proof(&proof, &session, "alice", "mesh"),
            "the proof verifies"
        );
        assert!(
            !super::verify_proof(&proof, &session, "bob", "mesh"),
            "another nickname fails"
        );
        let other_run = super::IdentityProof {
            run: JsUint::from(4),
            ..proof
        };
        assert!(
            !super::verify_proof(&other_run, &session, "alice", "mesh"),
            "another run fails"
        );
    }

    /// The fields of a proof have lengths, so no two claims share bytes: a proof for the nickname `a\0b`
    /// on the mesh `c` does not verify for the nickname `a` on the mesh `b\0c`.
    #[test]
    fn a_proof_does_not_verify_for_another_split_of_the_same_bytes() {
        let identity = Identity::generate();
        let session = AuthorKey::from([7u8; 32]);
        let proof = identity.prove(&session, "a\0b", "c", JsUint::from(1));
        assert!(
            super::verify_proof(&proof, &session, "a\0b", "c"),
            "the proof verifies for its own claim"
        );
        assert!(
            !super::verify_proof(&proof, &session, "a", "b\0c"),
            "the proof of one claim verified for another claim with the same bytes"
        );
    }

    /// The identity key is the one a restarted member keeps: its seed round-trips, so the
    /// same identity comes back from the state file.
    #[test]
    fn an_identity_round_trips_through_its_seed() {
        let identity = Identity::generate();
        let seed = identity.seed();
        let back = Identity::from_seed(&seed);
        assert_eq!(
            back.author_key(),
            identity.author_key(),
            "the same key comes back"
        );
    }
    use super::{Identity, decode_sig, dedup_key16, encode_hex, encode_pubkey, verify};
    use crate::AuthorKey;
    use habilis_network_util::js_number::{JsUint, MAX_SAFE_INTEGER};

    use crate::crypto;
    use std::fmt;
    #[test]
    fn sign_verify_round_trip() {
        let _guard = ::habilis_network_test_tracing::init();
        let identity = Identity::generate();
        let bytes = b"canonical message bytes";
        let signature = identity.sign(bytes);
        assert!(
            verify(&identity.public(), bytes, &signature),
            "a signature verifies with its key"
        );
    }

    #[test]
    fn tampered_bytes_fail_verification() {
        let _guard = ::habilis_network_test_tracing::init();
        let identity = Identity::generate();
        let signature = identity.sign(b"original");
        assert!(
            !verify(&identity.public(), b"tampered", &signature),
            "tampered bytes fail verification"
        );
    }

    #[test]
    fn wrong_key_fails_verification() {
        let _guard = ::habilis_network_test_tracing::init();
        let signer = Identity::generate();
        let other = Identity::generate();
        let bytes = b"hello";
        let signature = signer.sign(bytes);
        assert!(
            !verify(&other.public(), bytes, &signature),
            "a wrong key fails verification"
        );
    }

    #[test]
    fn pubkey_hex_round_trip() {
        let _guard = ::habilis_network_test_tracing::init();
        let identity = Identity::generate();
        let hex = encode_pubkey(&identity.public());
        assert_eq!(hex.len(), 64, "a public key hex is 64 characters");
        let key =
            AuthorKey::decode_hex(&hex).expect("the fixture hex is a valid author key encoding");
        assert_eq!(
            key.public_key(),
            Some(identity.public()),
            "the public key survives a hex round trip"
        );
    }

    #[test]
    fn sig_hex_round_trip() {
        let _guard = ::habilis_network_test_tracing::init();
        let identity = Identity::generate();
        let signature = identity.sign(b"x");
        let hex = encode_hex(&signature.to_bytes());
        assert_eq!(hex.len(), 128, "a signature hex is 128 characters");
        assert!(
            verify(
                &identity.public(),
                b"x",
                &decode_sig(&hex).expect("the fixture hex is a valid signature encoding")
            ),
            "the signature survives a hex round trip"
        );
    }

    /// Golden: the key is `SHA-256(pubkey text ‖ id bytes)[..16]`. The unsigned form hashes an
    /// empty pubkey text. The values were captured at the base commit.
    #[test]
    fn dedup_key16_is_pinned_for_a_fixed_pubkey_and_id() {
        let _guard = ::habilis_network_test_tracing::init();
        let pubkey = "ea4a6c63e29c520abef5507b132ec5f9954776aebebe7b92421eea691446d22c";
        let mut id = [0u8; 16];
        id[15] = 1;
        assert_eq!(
            encode_hex(dedup_key16(AuthorKey::decode_hex(pubkey).as_ref(), &id).as_bytes()),
            "c7ba26a2ed0d21f0e8913dd8b4456086",
            "the dedup key is pinned for a fixed key and id"
        );
        assert_eq!(
            encode_hex(dedup_key16(None, &id).as_bytes()),
            "7c3ccd10bb7ec37b46d37926ae627426",
            "the dedup key without a key is pinned"
        );
    }

    /// The seal key is the same key as before the secret went through a wiped key: the
    /// derivation of the plain bytes under the same label.
    #[test]
    fn the_seal_secret_is_the_derivation_of_the_identity_seed() {
        let _guard = ::habilis_network_test_tracing::init();
        let identity = Identity::generate();
        let by_hand = x25519_dalek::StaticSecret::from(*crypto::derive_secret(
            &identity.secret.to_bytes(),
            super::SEAL_ENC_LABEL,
        ));
        assert_eq!(
            identity.seal_secret().to_bytes(),
            by_hand.to_bytes(),
            "the seal secret is the derivation of the identity seed"
        );
        assert_eq!(
            identity.seal_public(),
            x25519_dalek::PublicKey::from(&by_hand),
            "the seal public key matches the seal secret"
        );
    }

    #[test]
    fn write_hex_writes_the_same_text_as_encode_hex() {
        struct Hex<'bytes>(&'bytes [u8]);
        impl fmt::Display for Hex<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                super::write_hex(f, self.0)
            }
        }
        let _guard = ::habilis_network_test_tracing::init();
        let bytes = [0x00, 0x0f, 0xa5, 0xff];
        assert_eq!(
            Hex(&bytes).to_string(),
            "000fa5ff",
            "bytes are formatted as lowercase hex"
        );
        assert_eq!(
            Hex(&bytes).to_string(),
            encode_hex(&bytes),
            "the hex formatter matches encode_hex"
        );
    }

    #[test]
    fn decode_rejects_bad_hex() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            AuthorKey::decode_hex("zz").is_none(),
            "a hex string with non-hex characters is refused as an author key"
        );
        assert!(
            AuthorKey::decode_hex("abc").is_none(),
            "an odd-length hex string is refused as an author key"
        ); // odd length
        assert!(
            decode_sig("00").is_err(),
            "a short signature hex is refused"
        ); // wrong length
    }

    /// A node keeps one seed in its state file. The member key that it shows is derived from the seed and the
    /// mesh id, so the same seed shows another key on another mesh and no two meshes are linked by it, and the
    /// key of the seed itself is never shown.
    #[test]
    fn the_member_key_of_a_mesh_is_derived_from_the_seed_and_the_mesh_id() {
        let _guard = ::habilis_network_test_tracing::init();
        let node = Identity::from_seed(&[7; 32]);
        let other = Identity::from_seed(&[8; 32]);

        let first = node.for_mesh("mesh-a").author_key();
        let second = node.for_mesh("mesh-b").author_key();

        assert_ne!(first, second, "one seed shows another key on another mesh");
        assert_eq!(
            first,
            node.for_mesh("mesh-a").author_key(),
            "the key of a mesh is the same at each start"
        );
        assert_ne!(
            first,
            node.author_key(),
            "the key of the seed itself is never shown"
        );
        assert_ne!(
            first,
            other.for_mesh("mesh-a").author_key(),
            "another seed shows another key on the same mesh"
        );
        let derived = node.for_mesh("mesh-a");
        let proof = derived.prove(
            &node.for_mesh("session").author_key(),
            "n",
            "mesh-a",
            JsUint::from(1),
        );
        assert_eq!(
            proof.identity.as_bytes(),
            first.as_bytes(),
            "the proof of a mesh is signed by the key of that mesh"
        );
    }

    #[test]
    fn decode_rejects_non_ascii_hex_without_panicking() {
        let _guard = ::habilis_network_test_tracing::init();
        // An inbound `pubkey`/`sig` is arbitrary UTF-8. A multibyte char of
        // even *byte* length (here `aéa` = 0x61 C3 A9 0x61, 4 bytes) positioned
        // so a 2-byte slice splits it must not panic on a non-char-boundary
        // slice: that is a one-message remote DoS reachable from
        // `verify_signature`. It decodes byte-wise and returns `Err`.
        assert!(
            AuthorKey::decode_hex("aéa").is_none(),
            "a non-ascii author hex is refused without a panic"
        );
        assert!(
            decode_sig("aéa").is_err(),
            "a non-ascii signature hex is refused without a panic"
        );
        // Pure multibyte input of even byte length, too.
        assert!(
            AuthorKey::decode_hex("€€").is_none(),
            "a multi-byte author hex is refused without a panic"
        ); // 6 bytes, all continuation/non-hex
    }
}
