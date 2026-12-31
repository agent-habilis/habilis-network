//! [`MessageBody`] — a protocol message body (UTF-8 text). Newlines and
//! tabs are allowed (multi-line snippets); other control characters are
//! rejected. Empty is legal: presence and `PeerInfo` messages use it.

use serde::de;
use std::fmt;
use std::str::FromStr;

use std::error;
/// A protocol message body — UTF-8 text. Newlines and tabs are allowed
/// (multi-line snippets); other control characters are rejected. Empty
/// is legal: presence and `PeerInfo` messages use it.
///
/// Deserialization is **validating** (not the derived transparent one): an
/// inbound body off the wire is run through `new`, so a message carrying
/// control characters (e.g. ANSI/terminal escapes) is rejected at
/// `Message::parse` instead of being embedded byte-for-byte in the surfaced
/// display string.
///
/// # Examples
///
/// A message body is text that holds no control characters.
///
/// ```
/// use habilis_network_protocol::messages::MessageBody;
///
/// let body = MessageBody::try_new("hello").expect("a valid body");
/// assert_eq!(body.as_str(), "hello");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, ::serde::Serialize)]
#[serde(transparent)]
pub struct MessageBody(String);

impl MessageBody {
    /// The wrapped string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for MessageBody {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl<'de> ::serde::Deserialize<'de> for MessageBody {
    fn deserialize<Decoder>(deserializer: Decoder) -> Result<Self, Decoder::Error>
    where
        Decoder: ::serde::Deserializer<'de>,
    {
        let raw = <String as ::serde::Deserialize>::deserialize(deserializer)?;
        Self::try_new(&raw).map_err(de::Error::custom)
    }
}

impl FromStr for MessageBody {
    type Err = BodyError;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Self::try_new(text)
    }
}

impl AsRef<str> for MessageBody {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

#[cfg(any(test, feature = "test-fixtures"))]
impl From<&str> for MessageBody {
    fn from(text: &str) -> Self {
        Self::try_new(text).expect(concat!(
            "invalid ",
            stringify!(MessageBody),
            " in test fixture"
        ))
    }
}

/// A message body with a control character other than tab or newline.
///
/// # Examples
///
/// A body with a control character returns this error.
///
/// ```
/// use habilis_network_protocol::messages::MessageBody;
///
/// let error = MessageBody::try_new("bell\u{7}").unwrap_err();
/// assert!(!error.to_string().is_empty());
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use]
pub struct BodyError(String);

impl fmt::Display for BodyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "message body must not contain control characters other than tab/newline, got {:?}",
            self.0
        )
    }
}

impl error::Error for BodyError {}

/// Whether `text` holds a control character other than tab, line feed and carriage return.
///
/// The scan reads 8 bytes at a time and decodes no character: a body can be tens of megabytes, and
/// the wasm32 build has no SIMD. In UTF-8 the controls are the bytes below 0x20, the byte 0x7F, and
/// 0xC2 before a byte from 0x80 to 0x9F (U+0080 to U+009F).
fn holds_control(text: &str) -> bool {
    const ONES: u64 = u64::from_ne_bytes([1; 8]);
    const LOW_BITS: u64 = ONES * 0x7f;
    // 0x80 in each byte of the word that is zero, and 0 in each other byte.
    let zeros = |word: u64| !(((word & LOW_BITS) + LOW_BITS) | word | LOW_BITS);
    let bytes: &[u8] = text.as_bytes();
    let (words, rest): (&[[u8; 8]], &[u8]) = bytes.as_chunks();
    // The last word is filled with spaces, which are no control.
    let mut last = [b' '; 8];
    last[..rest.len()].copy_from_slice(rest);
    let mut found = 0;
    let chunks = words.iter().chain([&last]);
    for (index, chunk) in chunks.enumerate() {
        let word = u64::from_ne_bytes(*chunk);
        let allowed = zeros(word ^ (ONES * u64::from(b'\t')))
            | zeros(word ^ (ONES * u64::from(b'\n')))
            | zeros(word ^ (ONES * u64::from(b'\r')));
        // A byte below 0x20 has none of its 3 high bits.
        found |= (zeros(word & (ONES * 0xe0)) & !allowed) | zeros(word ^ (ONES * 0x7f));
        if zeros(word ^ (ONES * 0xc2)) != 0 && holds_high_control(&bytes[index * 8..]) {
            return true;
        }
    }
    found != 0
}

/// Whether a character from U+0080 to U+009F starts in the first 8 bytes of `bytes`.
fn holds_high_control(bytes: &[u8]) -> bool {
    bytes
        .windows(2)
        .take(8)
        .any(|pair| pair[0] == 0xc2 && pair[1] < 0xa0)
}

impl MessageBody {
    /// Construct a body. Accepts any UTF-8 text; the only restriction is
    /// control characters other than `\t`/`\n`/`\r`.
    ///
    /// # Errors
    /// Returns [`BodyError`] if `value` contains a disallowed control
    /// character (e.g. NUL or other C0/C1 controls).
    pub fn try_new(value: &str) -> Result<Self, BodyError> {
        let value: String = value.to_owned();
        if holds_control(&value) {
            return Err(BodyError(value));
        }
        Ok(Self(value))
    }
}

impl AsRef<[u8]> for MessageBody {
    fn as_ref(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

#[cfg(test)]
mod body_tests {
    use habilis_network_property::{Property, collection};

    use super::{BodyError, MessageBody};

    /// The rule that the byte scan must give: a control character other than tab, line feed and
    /// carriage return.
    fn refused_by_character(text: &str) -> bool {
        text.chars()
            .any(|ch| ch.is_control() && !matches!(ch, '\n' | '\t' | '\r'))
    }

    /// The scan and the rule by character agree on `text`, and the error carries the whole text.
    fn assert_same_rule(text: &str) {
        let expected = refused_by_character(text).then(|| BodyError(text.to_owned()));
        assert_eq!(
            MessageBody::try_new(text).err(),
            expected,
            "the scan of {text:?}"
        );
    }

    // Controls, their neighbors, and characters whose bytes are near the ones of a control.
    const CHARACTERS: [char; 20] = [
        'a', ' ', '~', '\t', '\n', '\r', '\0', '\u{b}', '\u{1f}', '\u{7f}', '\u{80}', '\u{85}',
        '\u{9f}', '\u{a0}', '\u{bf}', '\u{c2}', 'é', '€', '日', '🎉',
    ];
    #[test]
    fn each_character_at_each_place_of_a_word_follows_the_rule_by_character() {
        let _guard = ::habilis_network_test_tracing::init();
        let supplementary = [0x1_0000, 0x1_0080, 0x1_f389, 0x10_ffff];
        for character in (0..=0xffff).chain(supplementary).filter_map(char::from_u32) {
            // Past 1 word of 8 bytes, so that a character of 4 bytes also crosses the border.
            for before in 0..9 {
                assert_same_rule(&format!("{}{character}", "a".repeat(before)));
                assert_same_rule(&format!("{}{character}tail of text", "é".repeat(before)));
            }
        }
    }

    #[test]
    fn prop_a_mix_of_characters_follows_the_rule_by_character() {
        let _guard = ::habilis_network_test_tracing::init();
        Property::new(4096).check(|input| {
            let text: Vec<char> =
                collection(input, 0..=40, |input| Ok(*input.choose(&CHARACTERS)?))?;
            assert_same_rule(&String::from_iter(text));
            Ok(())
        });
    }

    #[test]
    fn accepts_ascii() {
        let _guard = ::habilis_network_test_tracing::init();
        MessageBody::try_new("hello world")
            .expect("the literal body is ASCII text under the size limit");
        MessageBody::try_new("").expect("an empty body is a valid body");
        MessageBody::try_new("special chars: !@#$%^&*()")
            .expect("the special characters are printable ASCII, which a body accepts");
    }

    #[test]
    fn accepts_unicode() {
        let _guard = ::habilis_network_test_tracing::init();
        MessageBody::try_new("héllo")
            .expect("the literal is valid UTF-8 text, which a body accepts");
        MessageBody::try_new("emoji 🎉")
            .expect("the emoji is valid UTF-8 text, which a body accepts");
        MessageBody::try_new("日本語のメッセージ")
            .expect("the Japanese literal is valid UTF-8 text, which a body accepts");
    }

    #[test]
    fn accepts_newline_and_tab() {
        let _guard = ::habilis_network_test_tracing::init();
        MessageBody::try_new("line one\nline two")
            .expect("a newline is plain text, which a body accepts");
        MessageBody::try_new("col1\tcol2").expect("a tab is plain text, which a body accepts");
        MessageBody::try_new("crlf\r\nline")
            .expect("CR and LF are plain text, which a body accepts");
    }

    #[test]
    fn rejects_control_chars() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            MessageBody::try_new("nul\0byte").is_err(),
            "a body with a nul byte is refused"
        );
        assert!(
            MessageBody::try_new("bell\u{7}char").is_err(),
            "a body with a bell character is refused"
        );
    }

    #[test]
    fn serde_transparent_round_trip() {
        let _guard = ::habilis_network_test_tracing::init();
        let body = MessageBody::from("hello");
        let json =
            serde_json::to_string(&body).expect("a body is a string, which serde_json serializes");
        assert_eq!(
            json, "\"hello\"",
            "a message body serializes as a plain json string"
        );
        let parsed: MessageBody =
            serde_json::from_str(&json).expect("the JSON literal in this test is a valid body");
        assert_eq!(parsed, body, "a message body survives a json round trip");
    }

    #[test]
    fn deserialize_rejects_control_chars() {
        let _guard = ::habilis_network_test_tracing::init();
        // The validating Deserialize rejects a body a crafted wire message
        // could otherwise smuggle past `new` (e.g. a NUL or an ANSI escape).
        let with_nul: Result<MessageBody, _> = serde_json::from_str("\"evil\\u0000body\"");
        assert!(
            with_nul.is_err(),
            "a json body with a nul escape is refused"
        );
        let with_escape: Result<MessageBody, _> = serde_json::from_str("\"esc\\u001b[31m\"");
        assert!(
            with_escape.is_err(),
            "a json body with an escape sequence is refused"
        );
        // Newline/tab and ordinary text still round-trip.
        let with_line_feed: Result<MessageBody, _> = serde_json::from_str("\"line\\nfeed\"");
        assert!(
            with_line_feed.is_ok(),
            "a json body with a line feed is accepted"
        );
        let empty: Result<MessageBody, _> = serde_json::from_str("\"\"");
        assert!(empty.is_ok(), "an empty json body is accepted");
    }
}
