//! The sealed channel body: the encrypted form of a `state` or `meta` slice body.
//!
//! A sealed body is the tagged envelope `{"k":"enc","d":"<base64>"}`. Its `d` is the Base64 of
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
    /// An encrypted channel body (password-protected mesh only): `d` is Base64
    /// of `seal_symmetric(channel_key, plaintext)`.
    Enc {
        #[serde(rename = "d")]
        data: String,
    },
}

/// Seal a plain body under `key`, and wrap the Base64 of the sealed bytes in the `enc` envelope.
///
/// # Errors
/// The envelope does not encode, or the sealed text would pass `MAX_SEALED_BODY_BYTES`: no reader
/// opens such a body. The length is checked before the encryption.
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
    refuse_above_limit(plain.as_str().len())?;
    let blob = seal_error::seal_symmetric(key, plain.as_str().as_bytes());
    let json = serde_json::to_string(&SealedBody::Enc {
        data: seal_error::sealed_text(&blob),
    })
    .map_err(DocError::encode)?;
    Ok(MessageBody::try_new(&json)?)
}

/// Refuse a plain body of `plain_len` bytes whose sealed text [`decrypt_body`] would not decode.
fn refuse_above_limit(plain_len: usize) -> Result<(), DocError> {
    let blob_len = plain_len.saturating_add(seal_error::SEAL_SYMMETRIC_OVERHEAD);
    seal_error::sealed_text_fits(blob_len).map_err(DocError::Seal)
}

/// The escaped length of the sealed body that [`encrypt_body`] makes for a plain body of `plain_len`
/// bytes. The Base64 text of a blob has one length for one count of bytes, so the bound is the
/// length itself.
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
    // The blob is the 12-byte nonce, the ciphertext, and the 16-byte tag. A Base64 text has no
    // character to escape, so the escaped length is the one of the body with an empty text plus the
    // length of the text. The sums saturate: a count of bytes that passes the width of a 32-bit
    // target gives the largest bound, not a wrapped one.
    let blob_len = plain_len.saturating_add(seal_error::SEAL_SYMMETRIC_OVERHEAD);
    let text_len = seal_error::sealed_text_len(blob_len);
    let empty = serde_json::to_string(&SealedBody::Enc {
        data: String::new(),
    })
    .unwrap_or_default();
    let fixed = serde_json::to_string(&empty).map_or(usize::MAX, |escaped| escaped.len());
    fixed.saturating_add(text_len)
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
            let blob = seal_error::sealed_bytes(&data).ok()?;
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
        DocError, SealedBody, decrypt_body, encrypt_body, refuse_above_limit, sealed_body_len_bound,
    };
    use habilis_network_protocol::{MessageBody, SymmetricKey, seal_error};
    use habilis_network_util::consts::MAX_SEALED_BODY_BYTES;

    fn key(byte: u8) -> SymmetricKey {
        SymmetricKey::from([byte; 32])
    }

    /// The bound of the sealed length does not overflow, whatever the plain length, and it is the
    /// length of the text that it stands for, for every length that a string can be built for.
    #[test]
    fn the_mesh_key_length_bound_does_not_overflow_and_equals_the_built_text() {
        let built = |plain_len: usize| {
            let data = seal_error::sealed_text(&vec![0u8; plain_len + 12 + 16]);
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

    /// The sealed bytes of a channel body are Base64 text, whose cost is in proportion to its
    /// length. The Base58 of a body costs the square of the length: 128 `KiB` took 17 s to seal on the
    /// event loop. The text is pinned by its alphabet and its length, and a body of 128 `KiB` round
    /// trips.
    #[test]
    fn a_body_of_128_kib_is_sealed_as_base64_and_round_trips() {
        let _guard = ::habilis_network_test_tracing::init();
        let key = key(4);
        let text = "a".repeat(128 * 1024);
        let plain = MessageBody::try_new(&text).expect("a body");
        let enc = encrypt_body(&plain, &key).expect("encrypt");
        let SealedBody::Enc { data } = serde_json::from_str(enc.as_str()).expect("an envelope");
        assert_eq!(
            data.len(),
            (text.len() + 12 + 16).div_ceil(3) * 4,
            "the sealed text is not Base64 text with padding"
        );
        let in_alphabet = |byte: u8| byte.is_ascii_alphanumeric() || b"+/=".contains(&byte);
        assert!(
            data.bytes().all(in_alphabet),
            "the sealed text has a character outside the Base64 alphabet"
        );
        let escaped = serde_json::to_string(enc.as_str()).expect("a string");
        assert_eq!(
            escaped.len(),
            sealed_body_len_bound(text.len()),
            "the bound is not the escaped length of the sealed body"
        );
        assert_eq!(
            decrypt_body(enc.as_str(), Some(&key)).as_deref(),
            Some(text.as_str()),
            "a sealed body of 128 KiB does not round trip"
        );
    }

    /// The producer and the reader agree on the limit of a sealed text. The largest plain body
    /// that the producer takes makes a text that the reader decodes, and 1 byte more is refused by
    /// the producer, before the encryption: it would make a body that no reader opens. The rule is
    /// read through the length, because a body at the limit takes 20 s to seal in a debug build.
    #[test]
    fn the_largest_plain_body_fits_the_reader_and_one_byte_more_is_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        let largest = MAX_SEALED_BODY_BYTES / 4 * 3 - seal_error::SEAL_SYMMETRIC_OVERHEAD;
        assert!(refuse_above_limit(largest).is_ok(), "the largest body");
        assert_eq!(
            seal_error::sealed_text_len(largest + seal_error::SEAL_SYMMETRIC_OVERHEAD),
            MAX_SEALED_BODY_BYTES,
            "the text of the largest body is not the longest that the reader decodes"
        );
        assert!(
            matches!(refuse_above_limit(largest + 1), Err(DocError::Seal(_))),
            "a body whose sealed text no reader opens was taken"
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
