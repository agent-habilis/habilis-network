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
    use super::{decode, encode};

    #[test]
    fn each_length_of_rest_comes_back() {
        for bytes in [&b""[..], b"a", b"ab", b"abc", b"abcd", &[0xff; 32]] {
            assert_eq!(decode(encode(bytes)).expect("it decodes"), bytes);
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
