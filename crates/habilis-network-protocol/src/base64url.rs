//! The text form of bytes: Base64 with the URL-safe alphabet and no padding (RFC 4648,
//! section 5). It takes time in line with the length, and it has no character that JSON or a
//! URL escapes. Each value has 1 spelling: [`decode`] refuses every other one.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;

pub use base64::DecodeError;

/// The text of `bytes`.
///
/// # Examples
///
/// ```
/// use habilis_network_protocol::base64url;
///
/// assert_eq!(base64url::encode([0xfb, 0xff]), "-_8");
/// ```
#[must_use]
pub fn encode(bytes: impl AsRef<[u8]>) -> String {
    URL_SAFE_NO_PAD.encode(bytes)
}

/// The length of the text of `bytes` bytes: 4 characters for each 3 bytes, and 2 or 3 for a rest
/// of 1 or 2. It saturates, so a count that passes the width of the target gives the largest
/// length, not a wrapped one.
///
/// # Examples
///
/// ```
/// use habilis_network_protocol::base64url;
///
/// assert_eq!(base64url::encoded_len(32), 43);
/// assert_eq!(base64url::encoded_len(usize::MAX), usize::MAX);
/// ```
#[must_use]
pub fn encoded_len(bytes: usize) -> usize {
    (bytes / 3)
        .saturating_mul(4)
        .saturating_add((bytes % 3 * 4).div_ceil(3))
}

/// The bytes of a text that [`encode`] wrote.
///
/// # Errors
/// A [`DecodeError`] for padding, for a character of another alphabet, for a length that no bytes
/// have, and for a last character with bits that no byte takes.
///
/// # Examples
///
/// ```
/// use habilis_network_protocol::base64url;
///
/// assert_eq!(base64url::decode("-_8").expect("a text"), [0xfb, 0xff]);
/// assert!(base64url::decode("-_8=").is_err());
/// ```
pub fn decode(text: impl AsRef<[u8]>) -> Result<Vec<u8>, DecodeError> {
    URL_SAFE_NO_PAD.decode(text)
}

#[cfg(test)]
mod tests {
    use super::{decode, encode, encoded_len};

    #[test]
    fn the_length_is_that_of_the_text() {
        for count in 0..=100 {
            assert_eq!(
                encoded_len(count),
                encode(vec![0; count]).len(),
                "{count} bytes"
            );
        }
    }

    #[test]
    fn each_length_of_rest_comes_back() {
        for bytes in [&b""[..], b"a", b"ab", b"abc", b"abcd", &[0xff; 32]] {
            assert_eq!(
                decode(encode(bytes)).expect("it decodes"),
                bytes,
                "{bytes:?} comes back"
            );
        }
    }

    #[test]
    fn another_spelling_of_a_value_is_refused() {
        for (text, why) in [
            ("YQ==", "padding"),
            ("+/8", "the standard alphabet"),
            ("YR", "bits after the last byte"),
            ("Y", "a length that no bytes have"),
            ("YQ\n", "a character outside the alphabet"),
        ] {
            assert!(decode(text).is_err(), "{why} is refused: {text:?}");
        }
    }
}
