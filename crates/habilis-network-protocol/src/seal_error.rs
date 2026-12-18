//! End-to-end sealing of a directed frame body: a NaCl-sealed-box-style
//! construction so only the addressed recipient can read it. A relay still
//! forwards the frame and verifies its Ed25519 signature (which covers the
//! ciphertext), but cannot open it.
//!
//! Construction: a fresh **ephemeral** X25519 keypair per frame → ECDH with the
//! recipient's static X25519 public key → the shared secret is run through the
//! in-tree `derive_secret` KDF (SHA-256, domain-separated) into a 32-byte AEAD
//! key → ChaCha20-Poly1305. The ephemeral public key travels in the envelope, so
//! the recipient (holding the static secret) can re-derive the shared secret;
//! nobody else can. The ephemeral key gives forward secrecy; **sender
//! authenticity comes from the frame's Ed25519 signature**, not the box.
//!
//! The envelope is a small JSON object with Base58 fields, so it is a valid
//! [`MessageBody`] (UTF-8, no control characters).

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Key, Nonce};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use std::error::Error;
use std::fmt;
use x25519_dalek::{PublicKey, StaticSecret};
use zeroize::Zeroizing;

use super::MessageBody;
use super::crypto::{SymmetricKey, derive_secret};

/// KDF label separating the seal key from every other seed-derived secret, and
/// the AEAD associated data (bound into the tag).
const SEAL_LABEL: &[u8] = b"habilis-mesh/seal/v1";

/// AEAD associated data (construction tag) for the symmetric channel seal. The
/// key is already domain-separated by the caller (a `derive_secret` channel
/// label), so this only pins the construction version.
const SYM_AAD: &[u8] = b"habilis-mesh/sym/v1";

/// Envelope construction tag — bumped only on a breaking crypto change.
const ENVELOPE_VERSION: &str = "x25519-chacha20poly1305/1";

/// A sealed payload: the ephemeral X25519 public key, the AEAD nonce, and the
/// ciphertext (with the 16-byte Poly1305 tag appended by the AEAD).
struct Sealed {
    epk: [u8; 32],
    nonce: [u8; 12],
    ct: Vec<u8>,
}

/// The on-wire JSON form of a [`Sealed`] — Base58 fields keep it MessageBody-safe.
#[derive(Serialize, Deserialize)]
struct Envelope {
    #[serde(rename = "v")]
    version: String,
    epk: String,
    #[serde(rename = "n")]
    nonce: String,
    ct: String,
}

/// Why a seal does not open, or a sealed body does not decode.
///
/// # Examples
///
/// A blob opened with another key returns this error.
///
/// ```
/// use habilis_network_protocol::crypto::SymmetricKey;
/// use habilis_network_protocol::seal_error::{open_symmetric, seal_symmetric};
///
/// let blob = seal_symmetric(&SymmetricKey::from([9u8; 32]), b"state");
/// let result = open_symmetric(&SymmetricKey::from([8u8; 32]), &blob);
/// assert!(result.is_err());
/// ```
#[derive(Debug)]
#[non_exhaustive]
#[must_use]
pub enum SealError {
    /// The seal does not open, or a fixed check failed. The text says which.
    Failed(&'static str),
    /// The envelope names a version this build does not read.
    UnsupportedVersion(String),
    /// A value does not have the shape the seal needs.
    Invalid(String),
    /// A field does not decode.
    Source {
        /// The step that failed, for example `bad nonce`.
        step: &'static str,
        /// The error of the decoder.
        source: Box<dyn Error + Send + Sync>,
    },
}

impl SealError {
    fn with_step<E>(step: &'static str) -> impl FnOnce(E) -> Self
    where
        E: Into<Box<dyn Error + Send + Sync>>,
    {
        move |source| Self::Source {
            step,
            source: source.into(),
        }
    }
}

impl fmt::Display for SealError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Failed(text) => formatter.write_str(text),
            Self::Invalid(text) => formatter.write_str(text),
            Self::UnsupportedVersion(version) => {
                write!(formatter, "unsupported seal envelope version: {version}")
            }
            Self::Source { step, .. } => formatter.write_str(step),
        }
    }
}

impl Error for SealError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Source { source, .. } => Some(source.as_ref()),
            Self::Failed(_) | Self::UnsupportedVersion(_) | Self::Invalid(_) => None,
        }
    }
}

/// Seal `plaintext` to `recipient_pub`. Infallible in practice — the only
/// fallible step is AEAD encryption, which cannot fail for a well-formed
/// key/nonce.
fn seal(recipient_pub: &PublicKey, plaintext: &[u8]) -> Sealed {
    let mut eph_bytes = Zeroizing::new([0u8; 32]);
    rand::rng().fill_bytes(&mut *eph_bytes);
    let ephemeral = StaticSecret::from(*eph_bytes);
    let epk = PublicKey::from(&ephemeral);
    let shared = ephemeral.diffie_hellman(recipient_pub);

    let key = derive_secret(shared.as_bytes(), SEAL_LABEL);
    let cipher = ChaCha20Poly1305::new(Key::from_slice(&*key));
    let mut nonce = [0u8; 12];
    rand::rng().fill_bytes(&mut nonce);
    let ct = cipher
        .encrypt(
            Nonce::from_slice(&nonce),
            Payload {
                msg: plaintext,
                aad: SEAL_LABEL,
            },
        )
        .expect("ChaCha20-Poly1305 encryption cannot fail for a valid key/nonce");
    Sealed {
        epk: *epk.as_bytes(),
        nonce,
        ct,
    }
}

/// Open a [`Sealed`] with our static X25519 secret.
///
/// # Errors
/// # Errors
/// A [`SealError::Failed`] when the AEAD fails to authenticate: a wrong recipient
/// key or a tampered ciphertext or nonce.
fn unseal(our_secret: &StaticSecret, sealed: &Sealed) -> Result<Vec<u8>, SealError> {
    let shared = our_secret.diffie_hellman(&PublicKey::from(sealed.epk));
    let key = derive_secret(shared.as_bytes(), SEAL_LABEL);
    let cipher = ChaCha20Poly1305::new(Key::from_slice(&*key));
    cipher
        .decrypt(
            Nonce::from_slice(&sealed.nonce),
            Payload {
                msg: &sealed.ct,
                aad: SEAL_LABEL,
            },
        )
        .map_err(|_| SealError::Failed("unseal failed: wrong recipient key or tampered ciphertext"))
}

/// Seal `plaintext` (a serialized application payload) to `recipient_pub`, returning the
/// envelope as a [`MessageBody`] ready to drop into a directed frame.
///
/// # Errors
/// # Errors
/// A [`SealError::Invalid`] when the envelope (pure ASCII JSON) fails `MessageBody`
/// validation.
/// # Panics
/// If `Envelope` fails to serialize. Its fields are `String`s and a version
/// tag, so serialization cannot fail short of an allocator failure.
///
/// # Examples
///
/// Only the holder of the matching secret can open the body.
///
/// ```
/// use habilis_network_protocol::identity::Identity;
/// use habilis_network_protocol::seal_error::{seal_to_body, unseal_from_body};
///
/// let me = Identity::generate();
/// let body = seal_to_body(&me.seal_public(), "hello").expect("seal the body");
/// let text = unseal_from_body(&me.seal_secret(), &body).expect("open the body");
/// assert_eq!(text, "hello");
/// ```
pub fn seal_to_body(recipient_pub: &PublicKey, plaintext: &str) -> Result<MessageBody, SealError> {
    let sealed = seal(recipient_pub, plaintext.as_bytes());
    let envelope: Envelope = Envelope {
        version: ENVELOPE_VERSION.to_string(),
        epk: bs58::encode(sealed.epk).into_string(),
        nonce: bs58::encode(sealed.nonce).into_string(),
        ct: bs58::encode(sealed.ct).into_string(),
    };
    let json = serde_json::to_string(&envelope).expect("Envelope always serializes");
    MessageBody::try_new(&json).map_err(|error| SealError::Invalid(error.to_string()))
}

/// The escaped length of the sealed body that [`seal_to_body`] makes for a plain body of `plain_len`
/// bytes, at the longest Base58 text that each field can take.
///
/// A seal draws a fresh ephemeral key and nonce, and the Base58 text of one field can be a byte or
/// two shorter or longer than the text of the next seal of the same length. A caller that checks a
/// size needs one number, so it takes this bound.
///
/// # Examples
///
/// The bound is at least the length of a real sealed body.
///
/// ```
/// use habilis_network_protocol::identity::Identity;
/// use habilis_network_protocol::seal_error::{seal_to_body, sealed_to_body_len_bound};
///
/// let me = Identity::generate();
/// let body = seal_to_body(&me.seal_public(), "hello").expect("seal the body");
/// assert!(body.as_str().len() <= sealed_to_body_len_bound("hello".len()));
/// ```
#[must_use]
pub fn sealed_to_body_len_bound(plain_len: usize) -> usize {
    // Base58 takes at most 1.3657 characters per byte, and 138 percent is the bound used here. The
    // tag of the AEAD adds 16 bytes to the ciphertext. A Base58 text has no character to escape, so
    // the escaped length is the one of the envelope with empty fields plus the length of each text.
    // The sums saturate: a count of bytes that passes the width of a 32-bit target gives the
    // largest bound, not a wrapped one.
    let empty: Envelope = Envelope {
        version: ENVELOPE_VERSION.to_string(),
        epk: String::new(),
        nonce: String::new(),
        ct: String::new(),
    };
    let body = serde_json::to_string(&empty).unwrap_or_default();
    let fixed = serde_json::to_string(&body).map_or(usize::MAX, |escaped| escaped.len());
    fixed
        .saturating_add(base58_bound(32))
        .saturating_add(base58_bound(12))
        .saturating_add(base58_bound(plain_len.saturating_add(16)))
}

/// The most characters that the Base58 text of `bytes` bytes can have: 1.3657 a byte at most, and 138
/// percent is the bound, plus one. It is `bytes + 38 percent of bytes + 1`, summed so that no step
/// multiplies by 138: that product passes `usize::MAX` above 31 MB on a 32-bit target, and a
/// saturated product divided by 100 would fall below the count it bounds. The sum saturates, so a count
/// that passes the width of the target gives the largest bound, not a wrapped one.
///
/// # Examples
///
/// A text of the bound's length holds the Base58 of any bytes of that count.
///
/// ```
/// use habilis_network_protocol::seal_error::base58_bound;
///
/// assert_eq!(base58_bound(100), 139);
/// assert!(base58_bound(usize::MAX) >= usize::MAX);
/// ```
#[must_use]
pub fn base58_bound(bytes: usize) -> usize {
    let extra = bytes / 100 * 38 + bytes % 100 * 38 / 100;
    bytes.saturating_add(extra).saturating_add(1)
}

/// Open a sealed directed `body` with our static X25519 secret, recovering the
/// plaintext application payload string.
///
/// # Errors
/// # Errors
/// A [`SealError::Source`] when the body is not a sealed envelope or a field does
/// not decode, [`SealError::UnsupportedVersion`] for another envelope version, or
/// [`SealError::Failed`] when the seal does not open.
///
/// # Examples
///
/// ```
/// use habilis_network_protocol::identity::Identity;
/// use habilis_network_protocol::seal_error::{seal_to_body, unseal_from_body};
///
/// let me = Identity::generate();
/// let body = seal_to_body(&me.seal_public(), "hello").expect("seal the body");
/// assert_eq!(unseal_from_body(&me.seal_secret(), &body).expect("open"), "hello");
/// ```
pub fn unseal_from_body(
    our_secret: &StaticSecret,
    body: &MessageBody,
) -> Result<String, SealError> {
    let envelope: Envelope = serde_json::from_str(body.as_str())
        .map_err(SealError::with_step("body is not a sealed envelope"))?;
    if envelope.version != ENVELOPE_VERSION {
        return Err(SealError::UnsupportedVersion(envelope.version));
    }
    let epk: [u8; 32] =
        decode_array(&envelope.epk).map_err(SealError::with_step("bad ephemeral key"))?;
    let nonce: [u8; 12] =
        decode_array(&envelope.nonce).map_err(SealError::with_step("bad nonce"))?;
    let ct = bs58::decode(&envelope.ct)
        .into_vec()
        .map_err(SealError::with_step("bad ciphertext"))?;
    let plaintext = unseal(our_secret, &Sealed { epk, nonce, ct })?;
    String::from_utf8(plaintext)
        .map_err(SealError::with_step("decrypted payload is not valid UTF-8"))
}

fn decode_array<const N: usize>(encoded: &str) -> Result<[u8; N], SealError> {
    let bytes = bs58::decode(encoded)
        .into_vec()
        .map_err(SealError::with_step("invalid Base58"))?;
    bytes
        .try_into()
        .map_err(|_| SealError::Invalid(format!("expected {N} bytes")))
}

/// The bytes that [`seal_symmetric`] adds to a plaintext: the nonce and the authentication tag. A sealed blob is
/// the plaintext length plus this.
///
/// # Examples
///
/// ```
/// use habilis_network_protocol::crypto::SymmetricKey;
/// use habilis_network_protocol::seal_error::{SEAL_SYMMETRIC_OVERHEAD, seal_symmetric};
///
/// let blob = seal_symmetric(&SymmetricKey::from([9u8; 32]), b"state");
/// assert_eq!(blob.len(), b"state".len() + SEAL_SYMMETRIC_OVERHEAD);
/// ```
pub const SEAL_SYMMETRIC_OVERHEAD: usize = 12 + 16;

/// Symmetrically seal `plaintext` under a pre-shared `key` (a
/// mesh-password-derived channel key). Layout: `nonce(12) ‖ ct+tag`. Unlike
/// [`seal_to_body`] there is no ECDH — every holder of `key` can open it, which
/// is exactly the shared-channel (state/meta) model: membership already gated
/// the password, and this keeps the payload unreadable to a relay or a captured
/// frame.
#[must_use]
/// # Panics
/// Never in practice: ChaCha20-Poly1305 encryption cannot fail for a valid
/// key/nonce pair, and both are constructed here.
///
/// # Examples
///
/// Every holder of the key can open the blob.
///
/// ```
/// use habilis_network_protocol::crypto::SymmetricKey;
/// use habilis_network_protocol::seal_error::{open_symmetric, seal_symmetric};
///
/// let key = SymmetricKey::from([9u8; 32]);
/// let blob = seal_symmetric(&key, b"state");
/// assert_eq!(open_symmetric(&key, &blob).expect("open the blob"), b"state");
/// ```
pub fn seal_symmetric(key: &SymmetricKey, plaintext: &[u8]) -> Vec<u8> {
    let cipher = ChaCha20Poly1305::new(Key::from_slice(key.as_bytes()));
    let mut nonce = [0u8; 12];
    rand::rng().fill_bytes(&mut nonce);
    let ct = cipher
        .encrypt(
            Nonce::from_slice(&nonce),
            Payload {
                msg: plaintext,
                aad: SYM_AAD,
            },
        )
        .expect("ChaCha20-Poly1305 encryption cannot fail for a valid key/nonce");
    let mut out = Vec::with_capacity(nonce.len() + ct.len());
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&ct);
    out
}

/// Open a [`seal_symmetric`] blob with the same `key`.
///
/// # Errors
/// # Errors
/// [`SealError::Failed`] when the blob is too short to carry a nonce, or the AEAD
/// fails to authenticate (a wrong key or tampered bytes).
///
/// # Examples
///
/// ```
/// use habilis_network_protocol::crypto::SymmetricKey;
/// use habilis_network_protocol::seal_error::{open_symmetric, seal_symmetric};
///
/// let key = SymmetricKey::from([9u8; 32]);
/// let blob = seal_symmetric(&key, b"state");
/// assert_eq!(open_symmetric(&key, &blob).expect("open the blob"), b"state");
/// ```
pub fn open_symmetric(key: &SymmetricKey, blob: &[u8]) -> Result<Vec<u8>, SealError> {
    if blob.len() < 12 {
        return Err(SealError::Failed("symmetric blob too short for a nonce"));
    }
    let (nonce, ct) = blob.split_at(12);
    let cipher = ChaCha20Poly1305::new(Key::from_slice(key.as_bytes()));
    cipher
        .decrypt(
            Nonce::from_slice(nonce),
            Payload {
                msg: ct,
                aad: SYM_AAD,
            },
        )
        .map_err(|_| SealError::Failed("symmetric open failed: wrong key or tampered ciphertext"))
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod wire_vectors;

/// The sealed forms as a fuzz target: a symmetric blob, a directed envelope, and what a seal gives back.
#[cfg(test)]
mod fuzz {
    use std::path::Path;
    use std::{fs, str};

    use x25519_dalek::{PublicKey, StaticSecret};

    use super::{open_symmetric, seal_symmetric, seal_to_body, unseal_from_body};
    use crate::crypto::SymmetricKey;
    use crate::messages::MessageBody;

    /// The property of the sealed forms, for any bytes.
    ///
    /// - A blob of any bytes is opened or refused, and never panics; the bytes sealed and opened come back.
    /// - The bytes as the text of a sealed body are opened or refused, and never panic.
    /// - The bytes as a plain text, when the wire takes them as a body, are sealed to a key and opened by its secret to the same text.
    ///
    /// The keys are fixed, so the property is the same function on every run; the nonce of a seal is random, which is why no fixture of a seal is
    /// compared by bytes here.
    fn check_seals(bytes: &[u8]) {
        let key = SymmetricKey::from_bytes([3u8; 32]);
        let _ = open_symmetric(&key, bytes);
        let blob_opened = open_symmetric(&key, &seal_symmetric(&key, bytes)).ok();
        assert_eq!(
            blob_opened.as_deref(),
            Some(bytes),
            "a blob that is sealed opens to what was sealed"
        );

        let secret = StaticSecret::from([7u8; 32]);
        if let Ok(text) = str::from_utf8(bytes)
            && let Ok(body) = MessageBody::try_new(text)
        {
            let _ = unseal_from_body(&secret, &body);
            if let Ok(sealed) = seal_to_body(&PublicKey::from(&secret), text) {
                let body_opened = unseal_from_body(&secret, &sealed).ok();
                assert_eq!(
                    body_opened.as_deref(),
                    Some(text),
                    "a body that is sealed to a key opens with its secret to the same text"
                );
            }
        }
    }

    /// Any bytes, under the engine. Under `cargo test` this replays the checked-in corpus and crashes and runs no random input.
    #[test]
    fn seals_hold_for_any_bytes() {
        bolero::check!()
            .with_iterations(0)
            .for_each(|bytes: &[u8]| check_seals(bytes));
    }

    /// The golden vectors are the seeds: every seal fixture goes through the property as the bytes of the file, as its text and as its hex.
    #[test]
    fn seals_hold_for_the_golden_vectors() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("wire-vectors");
        let mut seen = 0;
        for entry in fs::read_dir(dir).expect("the fixtures are there") {
            let path = entry.expect("an entry").path();
            let name: &str = path
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("");
            if !name.starts_with("seal-") {
                continue;
            }
            let bytes = fs::read(&path).expect("a fixture reads");
            check_seals(&bytes);
            let text = bytes.strip_suffix(b"\n").unwrap_or(&bytes);
            check_seals(text);
            if path.extension().is_some_and(|extension| extension == "hex") {
                let mut raw = Vec::new();
                for pair in text.chunks(2) {
                    raw.push(
                        u8::from_str_radix(str::from_utf8(pair).expect("hex"), 16)
                            .expect("a hex digit"),
                    );
                }
                check_seals(&raw);
            }
            seen += 1;
        }
        assert!(seen >= 2, "the seal fixtures were found: {seen}");
    }
}

#[cfg(test)]
mod tests {
    use super::{
        ENVELOPE_VERSION, Envelope, SEAL_SYMMETRIC_OVERHEAD, SealError, open_symmetric,
        seal_symmetric, seal_to_body, sealed_to_body_len_bound, unseal_from_body,
    };
    use crate::crypto::SymmetricKey;
    use std::error::Error;
    use x25519_dalek::{PublicKey, StaticSecret};

    /// An error with a failing step names its cause through `source`, and one without a cause names none.
    #[test]
    fn a_seal_error_names_its_cause_when_it_has_one() {
        let caused = SealError::Source {
            step: "bad nonce",
            source: "short nonce".into(),
        };
        let cause = Error::source(&caused).expect("a cause");
        assert_eq!(cause.to_string(), "short nonce", "the cause of the step");

        let plain = SealError::Invalid("not an envelope".to_owned());
        assert!(Error::source(&plain).is_none(), "no cause to name");
    }

    /// A blob of 11 bytes is too short for a nonce and says so, and one of exactly 12 has a nonce and no
    /// ciphertext, so it fails to authenticate and says that instead.
    #[test]
    fn a_blob_of_the_length_of_a_nonce_has_a_nonce() {
        let eleven = open_symmetric(&key(1), &[0u8; 11]).expect_err("too short");
        let twelve = open_symmetric(&key(1), &[0u8; 12]).expect_err("no ciphertext");

        assert_eq!(
            eleven.to_string(),
            "symmetric blob too short for a nonce",
            "11 bytes"
        );
        assert_eq!(
            twelve.to_string(),
            "symmetric open failed: wrong key or tampered ciphertext",
            "12 bytes"
        );
    }

    fn key(byte: u8) -> SymmetricKey {
        SymmetricKey::from([byte; 32])
    }

    /// A bound is a bound: the sealed text of a body is never shorter than its plain length, so a plain
    /// length past what the 138 percent product can hold (about 31 MB on a 32-bit target) must give a
    /// bound that is not below it, where a saturated product divided by 100 would fall below.
    #[test]
    fn the_directed_length_bound_never_falls_below_the_plain_length() {
        let _guard = ::habilis_network_test_tracing::init();
        for plain_len in [usize::MAX / 138 + 1, usize::MAX / 2, usize::MAX - 16] {
            assert!(
                sealed_to_body_len_bound(plain_len) >= plain_len,
                "the bound of {plain_len} plain bytes is below the plain length"
            );
        }
    }

    /// The bound of the sealed length does not overflow, whatever the plain length: on a 32-bit
    /// target the product by 138 passes `usize::MAX` above about 31 MB, and a debug build panics. It
    /// is the same number as the length of the text that it stands for, for every length that a
    /// string can be built for, and it never falls when the plain length grows.
    #[test]
    fn the_directed_length_bound_does_not_overflow_and_equals_the_built_text() {
        let _guard = ::habilis_network_test_tracing::init();
        let built = |plain_len: usize| {
            let longest = |bytes: usize| "1".repeat(bytes * 138 / 100 + 1);
            let envelope = Envelope {
                version: ENVELOPE_VERSION.to_string(),
                epk: longest(32),
                nonce: longest(12),
                ct: longest(plain_len + 16),
            };
            let body = serde_json::to_string(&envelope).expect("an envelope serializes");
            serde_json::to_string(&body)
                .expect("a string serializes")
                .len()
        };
        for plain_len in [0usize, 1, 2, 31, 32, 33, 100, 1000, 3000, 70_000] {
            assert_eq!(
                sealed_to_body_len_bound(plain_len),
                built(plain_len),
                "the bound for {plain_len} plain bytes is not the length of the built text"
            );
        }
        let huge = sealed_to_body_len_bound(usize::MAX);
        assert!(
            huge >= sealed_to_body_len_bound(70_000),
            "the bound fell for a longer plain body"
        );
    }

    #[test]
    fn symmetric_round_trips() {
        let _guard = ::habilis_network_test_tracing::init();
        let key = key(7);
        for plaintext in [b"".as_slice(), b"hello state doc", &[0u8; 5000]] {
            let blob = seal_symmetric(&key, plaintext);
            assert_ne!(
                blob.as_slice(),
                plaintext,
                "ciphertext is not the plaintext"
            );
            assert_eq!(
                open_symmetric(&key, &blob)
                    .expect("the blob was sealed with this key just above, so it opens"),
                plaintext,
                "a symmetric seal opens to the plaintext"
            );
        }
    }

    #[test]
    fn a_sealed_blob_is_the_plaintext_length_plus_the_overhead() {
        let key = key(7);
        for length in [0, 1, 100, 5000] {
            let blob = seal_symmetric(&key, &vec![0u8; length]);
            assert_eq!(
                blob.len(),
                length + SEAL_SYMMETRIC_OVERHEAD,
                "a plaintext of {length} bytes must seal to the overhead more"
            );
        }
    }

    #[test]
    fn symmetric_wrong_key_or_tamper_fails() {
        let _guard = ::habilis_network_test_tracing::init();
        let blob = seal_symmetric(&key(1), b"the shared state");
        assert!(
            open_symmetric(&key(2), &blob).is_err(),
            "a wrong key must not open the blob"
        );
        let mut tampered = blob;
        *tampered
            .last_mut()
            .expect("the sealed blob is not empty, so there is a byte to flip") ^= 0x01;
        assert!(
            open_symmetric(&key(1), &tampered).is_err(),
            "a flipped byte must fail the AEAD tag"
        );
        assert!(
            open_symmetric(&key(1), &[0u8; 4]).is_err(),
            "a blob too short for a nonce must fail cleanly"
        );
    }

    fn keypair(byte: u8) -> (StaticSecret, PublicKey) {
        let secret = StaticSecret::from([byte; 32]);
        let public = PublicKey::from(&secret);
        (secret, public)
    }

    #[test]
    fn round_trips_to_the_recipient() {
        let _guard = ::habilis_network_test_tracing::init();
        let (secret, public) = keypair(1);
        let plaintext = r#"{"kind":"status-update","taskId":"7f3e"}"#;
        let body = seal_to_body(&public, plaintext)
            .expect("the plaintext in this test is valid input to seal");
        assert_eq!(
            unseal_from_body(&secret, &body)
                .expect("the body was sealed to this secret just above, so it unseals"),
            plaintext,
            "a sealed body opens to the recipient's plaintext"
        );
    }

    /// Golden: an envelope captured at the base commit opens to its plaintext. The nonce and the
    /// ephemeral key are random on seal, so this pins the open path and the envelope shape, and
    /// there is no golden for the seal path.
    #[test]
    fn a_fixed_envelope_opens_to_its_plaintext() {
        let _guard = ::habilis_network_test_tracing::init();
        let (secret, _public) = keypair(1);
        let body = crate::MessageBody::try_new(
            concat!(
                r#"{"v":"x25519-chacha20poly1305/1","#,
                r#""epk":"EuHtd9yCn95edmJqLKFeyXeoPw9nPzp1HTwdJEWEw9YL","#,
                r#""n":"AtaLN3mCmEyUj5ur","#,
                r#""ct":"79cUk28wvxuqaGBndLf5927gRbiTXuUAaSgPKp2Sho86SQcf1iSKCvXJnj9gvLrpDjSoUarapYeiR"}"#,
            ),
        )
        .expect("the JSON built in this test is a valid message body");
        assert_eq!(
            unseal_from_body(&secret, &body)
                .expect("the body was sealed to this secret just above, so it unseals"),
            r#"{"kind":"status-update","taskId":"7f3e"}"#,
            "a fixed envelope opens to its plaintext"
        );
    }

    #[test]
    fn a_wrong_recipient_cannot_open_it() {
        let _guard = ::habilis_network_test_tracing::init();
        let (_recipient, recipient_pub) = keypair(1);
        let (eavesdropper, _) = keypair(2);
        let body = seal_to_body(&recipient_pub, "secret")
            .expect("the secret in this test is a valid recipient key, so sealing succeeds");
        assert!(
            unseal_from_body(&eavesdropper, &body).is_err(),
            "a non-recipient must not be able to open the envelope"
        );
    }

    #[test]
    fn a_tampered_ciphertext_fails() {
        let _guard = ::habilis_network_test_tracing::init();
        let (secret, public) = keypair(3);
        let body = seal_to_body(&public, "the quick brown fox")
            .expect("the literal plaintext is valid input to seal");
        // Flip the last Base58 char of the `ct` field.
        let mut json: serde_json::Value =
            serde_json::from_str(body.as_str()).expect("the body text in this test is valid JSON");
        let ct = json["ct"]
            .as_str()
            .expect("the JSON in this test has a string field ct")
            .to_owned();
        let mut chars: Vec<char> = ct.chars().collect();
        let last = chars
            .last_mut()
            .expect("the ciphertext string is not empty, so there is a character to flip");
        *last = if *last == '1' { '2' } else { '1' };
        json["ct"] = serde_json::Value::String(chars.into_iter().collect());
        let tampered = crate::MessageBody::try_new(&json.to_string())
            .expect("the JSON built in this test is a valid message body");
        assert!(
            unseal_from_body(&secret, &tampered).is_err(),
            "a tampered ciphertext must fail the AEAD tag"
        );
    }

    #[test]
    fn seals_empty_and_large_payloads() {
        let _guard = ::habilis_network_test_tracing::init();
        let (secret, public) = keypair(4);
        for plaintext in ["", &"x".repeat(40_000)] {
            let body = seal_to_body(&public, plaintext)
                .expect("the plaintext in this test is valid input to seal");
            assert_eq!(
                unseal_from_body(&secret, &body)
                    .expect("the body was sealed to this secret just above, so it unseals"),
                plaintext,
                "empty and large payloads seal and open"
            );
        }
    }

    #[test]
    fn a_plaintext_body_does_not_open_as_sealed() {
        let _guard = ::habilis_network_test_tracing::init();
        let (secret, _) = keypair(5);
        let body = crate::MessageBody::try_new(r#"{"kind":"message"}"#)
            .expect("the literal JSON in this test is a valid message body");
        assert!(
            unseal_from_body(&secret, &body).is_err(),
            "an un-sealed body must not be mistaken for an envelope"
        );
    }
}
