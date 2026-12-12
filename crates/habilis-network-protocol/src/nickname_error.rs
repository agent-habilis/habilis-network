use serde::de;
use std::borrow::Borrow;
use std::fmt;
use std::str::FromStr;

use std::error;
/// An agent nickname — an ASCII identifier.
///
/// 1..=32 scalar values from `a-z A-Z 0-9 - _ .`, the first a letter or a
/// digit, and not `.` or `..`. The wordlist generator (`Nickname::random`)
/// emits `word-word` pairs.
///
/// Deserialization is **validating** (not the derived transparent one): an
/// inbound `author`/`reply` off the wire is run through `new`, so a message
/// carrying a character outside the allow-list, or an over-length nickname,
/// is rejected at `Message::parse` instead of reaching the surfaced display
/// string (terminal-injection / `<nick>`/`#mesh` spoofing / a look-alike
/// of another member's name).
///
/// # Examples
///
/// A nickname checks its text on the way in, and a random one always passes the check.
///
/// ```
/// use habilis_network_protocol::Nickname;
///
/// let nick = Nickname::try_new("alice").expect("a valid nickname");
/// assert_eq!(nick.as_str(), "alice");
///
/// let random = Nickname::random();
/// assert!(Nickname::try_new(random.as_str()).is_ok());
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, ::serde::Serialize)]
#[serde(transparent)]
pub struct Nickname(String);

impl Nickname {
    /// The wrapped string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Nickname {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl<'de> ::serde::Deserialize<'de> for Nickname {
    fn deserialize<Decoder>(deserializer: Decoder) -> Result<Self, Decoder::Error>
    where
        Decoder: ::serde::Deserializer<'de>,
    {
        let raw = <String as ::serde::Deserialize>::deserialize(deserializer)?;
        Self::try_new(&raw).map_err(de::Error::custom)
    }
}

impl FromStr for Nickname {
    type Err = NicknameError;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Self::try_new(text)
    }
}

impl AsRef<str> for Nickname {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl Borrow<str> for Nickname {
    fn borrow(&self) -> &str {
        &self.0
    }
}

#[cfg(any(test, feature = "test-fixtures"))]
impl From<&str> for Nickname {
    fn from(text: &str) -> Self {
        Self::try_new(text).expect(concat!(
            "invalid ",
            stringify!(Nickname),
            " in test fixture"
        ))
    }
}

/// Why a nickname was refused: its length, or a character outside the allowed set.
///
/// # Examples
///
/// A rejected nickname returns an error that says why.
///
/// ```
/// use habilis_network_protocol::Nickname;
///
/// let error = Nickname::try_new("").unwrap_err();
/// assert!(!error.to_string().is_empty());
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
#[must_use]
pub enum NicknameError {
    /// The nickname is not the right length.
    Length(usize),
    /// The nickname has a character outside the alphabet.
    Charset(String),
}

impl fmt::Display for NicknameError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NicknameError::Length(len) => {
                write!(
                    formatter,
                    "nickname must be {}..={} characters, got {len}",
                    super::identifier::MIN_CHARS,
                    super::identifier::MAX_CHARS
                )
            }
            NicknameError::Charset(value) => {
                write!(
                    formatter,
                    "nickname must be a-z, A-Z, 0-9, -, _ or ., start with a letter or digit, and not be . or .., got {value:?}"
                )
            }
        }
    }
}

impl error::Error for NicknameError {}

impl Nickname {
    /// Validate and construct a nickname.
    ///
    /// # Errors
    /// Returns [`NicknameError`] if `value` is empty, longer than 32
    /// characters, is `.` or `..`, starts with anything but a letter or a
    /// digit, or contains a scalar outside the allow-list (see
    /// `identifier::is_allowed_nickname_char`).
    pub fn try_new(value: &str) -> Result<Self, NicknameError> {
        let value: String = value.to_owned();
        let count = value.chars().count();
        if !(super::identifier::MIN_CHARS..=super::identifier::MAX_CHARS).contains(&count) {
            return Err(NicknameError::Length(count));
        }
        if value == "." || value == ".." {
            return Err(NicknameError::Charset(value));
        }
        let first: Option<char> = value.chars().next();
        let first_ok = first.is_some_and(|first| first.is_ascii_alphanumeric());
        if !first_ok
            || !value
                .chars()
                .all(super::identifier::is_allowed_nickname_char)
        {
            return Err(NicknameError::Charset(value));
        }
        Ok(Self(value))
    }

    /// Generate a random `word-word` nickname from the curated wordlist.
    ///
    /// # Panics
    /// Never in practice: the curated wordlist is a non-empty,
    /// lowercase-ASCII constant, so selection and validation always
    /// succeed.
    #[must_use]
    pub fn random() -> Self {
        Self::try_new(&super::wordlist::random_pair())
            .expect("wordlist combinations are always valid nicknames")
    }
}

#[cfg(test)]
mod tests {
    use super::Nickname;

    #[test]
    fn accepts_valid_nicknames() {
        let _guard = ::habilis_network_test_tracing::init();
        for ok in [
            "a",
            "alice",
            "swift-cedar",
            "alice-bot-7",
            "snake_case",
            "abc123",
            "Alice",     // uppercase
            "1abc",      // leading digit
            "alice.bot", // a dot, not the whole name
        ] {
            Nickname::try_new(ok).unwrap_or_else(|_| panic!("expected {ok} to validate"));
        }
    }

    #[test]
    fn rejects_empty_and_overlong() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            Nickname::try_new("").is_err(),
            "an empty nickname is refused"
        );
        let too_long = "a".repeat(super::super::identifier::MAX_CHARS + 1);
        assert!(
            Nickname::try_new(&too_long).is_err(),
            "an overlong nickname is refused"
        );
    }

    #[test]
    fn length_cap_is_exactly_32_characters() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            Nickname::try_new(&"a".repeat(32)).is_ok(),
            "a 32-character nickname is accepted"
        );
        assert!(
            Nickname::try_new(&"a".repeat(33)).is_err(),
            "a 33-character nickname is refused"
        );
    }

    #[test]
    fn rejects_unsafe_chars() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            Nickname::try_new("alice bot").is_err(),
            "a space in a nickname is refused"
        ); // space
        assert!(
            Nickname::try_new("alice/bob").is_err(),
            "a slash in a nickname is refused"
        ); // path sep
        assert!(
            Nickname::try_new("alice\\bob").is_err(),
            "a backslash in a nickname is refused"
        ); // path sep
        assert!(
            Nickname::try_new("alice\nbob").is_err(),
            "a newline in a nickname is refused"
        ); // newline
        assert!(
            Nickname::try_new("alice\0bob").is_err(),
            "a nul byte in a nickname is refused"
        ); // NUL
        assert!(
            Nickname::try_new("alice\u{7}bob").is_err(),
            "a bell character in a nickname is refused"
        ); // bell control
        assert!(
            Nickname::try_new("alice\u{202E}bob").is_err(),
            "a right-to-left override in a nickname is refused"
        ); // RLO (bidi override)
        assert!(
            Nickname::try_new("alice\u{200F}bob").is_err(),
            "a right-to-left mark in a nickname is refused"
        ); // RLM (bidi mark)
        assert!(
            Nickname::try_new("alice\u{61C}bob").is_err(),
            "an arabic letter mark in a nickname is refused"
        ); // ALM (Arabic letter mark)
        assert!(
            Nickname::try_new("a<b").is_err(),
            "a less-than sign in a nickname is refused"
        ); // reserved for <nick>
        assert!(
            Nickname::try_new("a>b").is_err(),
            "a greater-than sign in a nickname is refused"
        ); // reserved for <nick>
        assert!(
            Nickname::try_new("a#b").is_err(),
            "a hash sign in a nickname is refused"
        ); // reserved for #mesh
    }

    #[test]
    fn rejects_shell_metacharacters_and_extra_zero_width_chars() {
        let _guard = ::habilis_network_test_tracing::init();
        // A nickname is embedded raw in a filename (`<nick>.ipc.sock`,
        // `<nick>.tracing.log`) and surfaced in `--output json` and the
        // display conventions; a shell metacharacter in it must never be
        // mistaken for shell syntax by a script that builds a command line
        // from one. The allow-list refuses these outright: they are not in
        // `a-z A-Z 0-9 - _ .`.
        for ch in [
            '$', '(', ')', ';', '|', '&', '"', '\'', '{', '}', '`', '*', '?', '!', '~', '=',
        ] {
            let candidate = format!("a{ch}b");
            assert!(
                Nickname::try_new(&candidate).is_err(),
                "a nickname with the shell metacharacter {ch:?} must be refused"
            );
        }
        // Zero-width scalars, bidi overrides, confusable look-alikes, and
        // every non-ASCII script are refused the same way, by not being in
        // the allow-list — not case by case.
        for ch in ['\u{200B}', '\u{2060}', '\u{FEFF}', '\u{200D}', 'é', 'あ'] {
            let candidate = format!("a{ch}b");
            assert!(
                Nickname::try_new(&candidate).is_err(),
                "a nickname with the scalar {ch:?} outside the allow-list must be refused"
            );
        }
    }

    #[test]
    fn rejects_dot_and_dot_dot_and_a_leading_dot_dash_or_underscore() {
        let _guard = ::habilis_network_test_tracing::init();
        for bad in [".", "..", ".alice", "-alice", "_alice"] {
            assert!(
                Nickname::try_new(bad).is_err(),
                "{bad:?} must be refused: `.`/`..` are path-navigation sequences, and a \
                 nickname must start with a letter or a digit"
            );
        }
    }

    #[test]
    fn random_always_validates() {
        let _guard = ::habilis_network_test_tracing::init();
        for _ in 0..20 {
            let nickname = Nickname::random();
            Nickname::try_new(nickname.as_str()).expect("random must round-trip");
        }
    }

    #[test]
    fn serde_transparent_round_trip() {
        let _guard = ::habilis_network_test_tracing::init();
        let nickname = Nickname::from("swift-cedar");
        let json = serde_json::to_string(&nickname)
            .expect("a nickname is a string, which serde_json serializes");
        assert_eq!(
            json, "\"swift-cedar\"",
            "a nickname serializes as a plain json string"
        );
        let parsed: Nickname =
            serde_json::from_str(&json).expect("the JSON string in this test is a valid nickname");
        assert_eq!(parsed, nickname, "a nickname survives a json round trip");
    }

    #[test]
    fn deserialize_rejects_unsafe_nicknames() {
        let _guard = ::habilis_network_test_tracing::init();
        // The validating Deserialize rejects what `new` rejects, so a crafted
        // wire nickname can't bypass the charset/length rules.
        let with_hash: Result<Nickname, _> = serde_json::from_str("\"a#b\"");
        assert!(with_hash.is_err(), "a hash in a json nickname is refused"); // reserved
        let with_less_than: Result<Nickname, _> = serde_json::from_str("\"a<b\"");
        assert!(
            with_less_than.is_err(),
            "a less-than sign in a json nickname is refused"
        ); // reserved
        let with_bell: Result<Nickname, _> = serde_json::from_str("\"a\\u0007b\"");
        assert!(with_bell.is_err(), "a bell in a json nickname is refused"); // bell
        let with_rlo: Result<Nickname, _> = serde_json::from_str("\"a\\u202Eb\"");
        assert!(
            with_rlo.is_err(),
            "a right-to-left override in a json nickname is refused"
        ); // RLO bidi
        let empty: Result<Nickname, _> = serde_json::from_str("\"\"");
        assert!(empty.is_err(), "an empty json nickname is refused"); // empty
        let overlong = format!("\"{}\"", "a".repeat(33));
        let overlong_nickname: Result<Nickname, _> = serde_json::from_str(&overlong);
        assert!(
            overlong_nickname.is_err(),
            "an overlong json nickname is refused"
        );
        // A valid nickname still round-trips.
        let plain: Result<Nickname, _> = serde_json::from_str("\"swift-cedar\"");
        assert!(plain.is_ok(), "a plain json nickname is accepted");
    }
}
