//! The sealed channel body: the encrypted form of a `state` or `meta` slice body.
//!
//! A sealed body is the tagged envelope `{"k":"enc","d":"<base58>"}`. Its `d` is the Base58 of
//! `seal_symmetric(channel_key, plaintext)`, so a relay or a captured frame sees only opaque bytes.
//! A passwordless mesh passes a plain body through; a passworded mesh refuses one.

use serde::{Deserialize, Serialize};

use habilis_network_protocol::SymmetricKey;

use crate::DocError;
use habilis_network_protocol::messages::MessageBody;

use habilis_network_protocol::seal_error;

/// The tagged envelope of a sealed channel body.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "k", rename_all = "snake_case")]
enum SealedBody {
    /// An encrypted channel body (password-protected mesh only): `d` is Base58
    /// of `seal_symmetric(channel_key, plaintext)`.
    Enc {
        #[serde(rename = "d")]
        data: String,
    },
}

/// Seal a plain body under `key`, and wrap the Base58 of the sealed bytes in the `enc` envelope.
///
/// # Errors
/// The envelope does not encode, or the sealed body exceeds the size limit.
///
/// # Examples
///
/// A sealed body does not open without its key.
///
/// ```
/// use habilis_network_doc::wire::{decrypt_body, encrypt_body};
/// use habilis_network_protocol::MessageBody;
/// use habilis_network_protocol::SymmetricKey;
///
/// let key = SymmetricKey::from([9u8; 32]);
/// let plain = MessageBody::try_new("hello").expect("a body");
/// let sealed = encrypt_body(&plain, &key).expect("a sealed body");
/// assert_eq!(decrypt_body(sealed.as_str(), Some(&key)).as_deref(), Some("hello"));
/// ```
pub fn encrypt_body(plain: &MessageBody, key: &SymmetricKey) -> Result<MessageBody, DocError> {
    let blob = seal_error::seal_symmetric(key, plain.as_str().as_bytes());
    let json = serde_json::to_string(&SealedBody::Enc {
        data: bs58::encode(blob).into_string(),
    })
    .map_err(DocError::encode)?;
    Ok(MessageBody::try_new(&json)?)
}

/// The escaped length of the sealed body with an empty text: `"{\"k\":\"enc\",\"d\":\"\"}"`, with its quotes. A test builds the
/// envelope and checks the count, so a change of the field names cannot pass.
const SEALED_ENVELOPE_LEN: usize = 28;

/// The escaped length of the sealed body that [`encrypt_body`] makes for a plain body of `plain_len`
/// bytes, at the longest Base58 text that the blob can take.
///
/// A seal draws a fresh nonce, and the Base58 text of one blob can be a byte or two shorter or longer
/// than the text of the next blob of the same length. A caller that checks a size needs one number,
/// so it takes this bound.
///
/// # Examples
///
/// The bound is at least the length of a real sealed body.
///
/// ```
/// use habilis_network_doc::wire::{encrypt_body, sealed_body_len_bound};
/// use habilis_network_protocol::{MessageBody, SymmetricKey};
///
/// let key = SymmetricKey::from([9u8; 32]);
/// let plain = MessageBody::try_new("hello").expect("a body");
/// let sealed = encrypt_body(&plain, &key).expect("a sealed body");
/// assert!(sealed.as_str().len() <= sealed_body_len_bound("hello".len()));
/// ```
#[must_use]
pub fn sealed_body_len_bound(plain_len: usize) -> usize {
    // The blob is the 12-byte nonce, the ciphertext, and the 16-byte tag. Base58 takes at most
    // 1.3657 characters per byte, and `base58_bound` is the bound used here. A Base58 text has no
    // character to escape, so the escaped length is the one of the body with an empty text plus the
    // length of the text. The sums saturate: a count of bytes that passes the width of a 32-bit
    // target gives the largest bound, not a wrapped one.
    const NONCE_AND_TAG: usize = 12 + 16;
    let blob_len = plain_len.saturating_add(NONCE_AND_TAG);
    let text_len = seal_error::base58_bound(blob_len);
    SEALED_ENVELOPE_LEN.saturating_add(text_len)
}

/// Recover the plaintext body string. With a `key` (passworded mesh) the body
/// **must** be a sealed `enc` envelope: it is opened, and any other body is
/// rejected (`None`) so cleartext can never slip past the encryption guarantee.
/// Without a key (passwordless) a body is returned unchanged. `None` also when
/// an `enc` body can't be opened (wrong key / malformed) — the caller treats a
/// `None` as an opaque no-op.
///
/// # Examples
///
/// An encrypted body does not open without its key.
///
/// ```
/// use habilis_network_doc::wire::{decrypt_body, encrypt_body};
/// use habilis_network_protocol::MessageBody;
/// use habilis_network_protocol::SymmetricKey;
///
/// let key = SymmetricKey::from([9u8; 32]);
/// let plain = MessageBody::try_new("hello").expect("a body");
/// let sealed = encrypt_body(&plain, &key).expect("a sealed body");
/// assert!(decrypt_body(sealed.as_str(), None).is_none());
/// ```
#[must_use]
pub fn decrypt_body(body: &str, key: Option<&SymmetricKey>) -> Option<String> {
    let op: Result<SealedBody, _> = serde_json::from_str(body);
    match op {
        Ok(SealedBody::Enc { data }) => {
            let key = key?;
            let blob = bs58::decode(&data).into_vec().ok()?;
            let plain = seal_error::open_symmetric(key, &blob).ok()?;
            String::from_utf8(plain).ok()
        }
        // A body that is not sealed: passthrough on a passwordless mesh (no key), but
        // rejected on a passworded one — encryption is enforced, not optional.
        _ => match key {
            Some(_) => None,
            None => Some(body.to_owned()),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::{
        SEALED_ENVELOPE_LEN, SealedBody, decrypt_body, encrypt_body, sealed_body_len_bound,
    };
    use habilis_network_property::{Paths, Property, bytes, mutated, text};
    use habilis_network_protocol::{MessageBody, SymmetricKey};

    fn key(byte: u8) -> SymmetricKey {
        SymmetricKey::from([byte; 32])
    }

    #[test]
    fn prop_a_decrypt_of_any_body_takes_no_sealed_one_without_a_key() {
        let _guard = ::habilis_network_test_tracing::init();
        Property::new(512).check(|input| {
            let raw = String::from_utf8_lossy(&bytes(input, 0..=120)?).into_owned();
            // Base58 text, so that the decode passes and the seal is what refuses.
            let data = bs58::encode(bytes(input, 0..=60)?).into_string();
            let sealed = serde_json::to_string(&SealedBody::Enc { data }).expect("serializes");
            assert_eq!(decrypt_body(&sealed, None), None, "no key, no plain text");
            assert_eq!(
                decrypt_body(&sealed, Some(&key(1))),
                None,
                "not sealed by this key"
            );
            assert_eq!(decrypt_body(&raw, Some(&key(1))), None, "a passworded mesh");
            Ok(())
        });
    }

    /// The seal is authenticated: an edit of a sealed body is refused, or changed nothing that counts.
    #[test]
    fn prop_a_mutated_sealed_body_gives_the_plain_text_or_nothing() {
        let _guard = ::habilis_network_test_tracing::init();
        let plain = MessageBody::try_new("the plain text").expect("a body");
        let sealed = encrypt_body(&plain, &key(1)).expect("it seals");
        assert_eq!(
            decrypt_body(sealed.as_str(), Some(&key(1))).as_deref(),
            Some(plain.as_str()),
            "the sealed body opens: {sealed:?}"
        );
        let mut with_the_key = Paths::default();
        let mut without_a_key = Paths::default();
        Property::new(1024).check(|input| {
            let edited = mutated(input, sealed.as_str().as_bytes())?;
            let edited = String::from_utf8_lossy(&edited);
            if let Some(opened) = decrypt_body(&edited, Some(&key(1))) {
                assert_eq!(opened, plain.as_str(), "{edited:?}");
            }
            with_the_key.record(decrypt_body(&edited, Some(&key(1))).is_some());
            // Space around the JSON changes no sealed byte, so this body opens. Its result is
            // known before, so it is not recorded.
            let space = text(input, 0..=4, " \t\r\n")?;
            let padded = format!("{space}{}{space}", sealed.as_str());
            let opened = decrypt_body(&padded, Some(&key(1)));
            assert_eq!(
                opened.as_deref(),
                Some(plain.as_str()),
                "a padded body: {padded:?}"
            );
            let passed = decrypt_body(&edited, None);
            if let Some(passed) = &passed {
                assert_eq!(
                    passed.as_str(),
                    edited,
                    "a plain body passes as it is: {edited:?}"
                );
            }
            without_a_key.record(passed.is_some());
            Ok(())
        });
        // The seal covers each byte of the body, so almost no edit opens. The accepted side is the
        // padded body above, in each case, and `enc_body_round_trips_and_hides_the_value`: the property is red
        // if the key opens nothing.
        with_the_key.assert_refused("decrypt_body with the key");
        without_a_key.assert_both("decrypt_body without a key");
    }

    /// A bound is a bound: the sealed text of a body is never shorter than its plain length, so a plain
    /// length past what the 138 percent product can hold (about 31 MB on a 32-bit target) must give a
    /// bound that is not below it.
    #[test]
    fn the_mesh_key_length_bound_never_falls_below_the_plain_length() {
        for plain_len in [usize::MAX / 138 + 1, usize::MAX / 2, usize::MAX - 28] {
            assert!(
                sealed_body_len_bound(plain_len) >= plain_len,
                "the bound of {plain_len} plain bytes is below the plain length"
            );
        }
    }

    /// The bound of the sealed length does not overflow, whatever the plain length, and it is the
    /// length of the text that it stands for, for every length that a string can be built for.
    #[test]
    fn the_mesh_key_length_bound_does_not_overflow_and_equals_the_built_text() {
        let built = |plain_len: usize| {
            let blob_len = plain_len + 12 + 16;
            let data = "1".repeat(blob_len * 138 / 100 + 1);
            let body = serde_json::to_string(&SealedBody::Enc { data }).expect("a body");
            serde_json::to_string(&body).expect("a string").len()
        };
        for plain_len in [0usize, 1, 2, 31, 32, 33, 100, 1000, 3000, 70_000] {
            assert_eq!(
                sealed_body_len_bound(plain_len),
                built(plain_len),
                "the bound for {plain_len} plain bytes is not the length of the built text"
            );
        }
        let huge = sealed_body_len_bound(usize::MAX);
        assert!(
            huge >= sealed_body_len_bound(70_000),
            "the bound fell for a longer plain body"
        );
    }

    /// The escaped length of an envelope with an empty text is the constant that the bound adds to the text.
    #[test]
    fn the_sealed_envelope_length_is_the_escaped_empty_envelope() {
        let empty = serde_json::to_string(&SealedBody::Enc {
            data: String::new(),
        })
        .expect("a body");
        let escaped = serde_json::to_string(&empty).expect("a string");
        assert_eq!(
            escaped.len(),
            SEALED_ENVELOPE_LEN,
            "the constant is not the escaped length of the empty envelope"
        );
    }

    /// A plain slice body, as the store writes it.
    fn plain_body() -> MessageBody {
        MessageBody::try_new(r#"{"version":1,"value":{"board":"x"}}"#).expect("a slice body")
    }

    #[test]
    fn enc_body_round_trips_and_hides_the_value() {
        let _guard = ::habilis_network_test_tracing::init();
        let key = key(3);
        let plain = plain_body();
        let enc = encrypt_body(&plain, &key).expect("encrypt");
        assert_ne!(
            enc.as_str(),
            plain.as_str(),
            "wire body is not the plaintext"
        );
        assert!(
            !enc.as_str().contains("board"),
            "the value must not leak into the ciphertext body"
        );
        let recovered = decrypt_body(enc.as_str(), Some(&key)).expect("decrypt");
        assert_eq!(
            recovered,
            plain.as_str(),
            "an enc body round trips to the recovered plaintext"
        );
    }

    #[test]
    fn enc_body_needs_the_right_key() {
        let _guard = ::habilis_network_test_tracing::init();
        let enc =
            encrypt_body(&plain_body(), &key(1)).expect("the body encrypts under a fresh key");
        assert!(
            decrypt_body(enc.as_str(), Some(&key(2))).is_none(),
            "wrong key"
        );
        assert!(decrypt_body(enc.as_str(), None).is_none(), "no key");
    }

    #[test]
    fn decrypt_enforces_encryption_only_when_keyed() {
        let _guard = ::habilis_network_test_tracing::init();
        let plain = plain_body();
        // Passwordless (no key): a body that is not sealed is returned verbatim.
        assert_eq!(
            decrypt_body(plain.as_str(), None).as_deref(),
            Some(plain.as_str()),
            "decrypt enforces encryption only when keyed"
        );
        // Passworded (key set): a body that is not sealed is rejected — cleartext can't
        // slip past the encryption guarantee.
        assert!(
            decrypt_body(plain.as_str(), Some(&key(7))).is_none(),
            "a plain body is refused when keyed"
        );
    }
}

#[cfg(kani)]
mod proofs;
