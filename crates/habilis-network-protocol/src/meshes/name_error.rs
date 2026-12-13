//! [`MeshName`] — a human-readable mesh label, bound cryptographically
//! into the topic id. An ASCII allow-list like `Nickname` (see
//! `crate::ident`), widened for a mesh name's own use with the path
//! separator `/` and `:` (review round 2, R6: the owner's decided set, not
//! the full RFC 3986 URL punctuation an earlier reading widened it to), so
//! it can still be a URL. The newtype is the single validation point.

use std::fmt;
use std::str::FromStr;

use crate::{identifier, wordlist};

use std::error;
/// A human-readable mesh label, bound cryptographically into the topic id.
///
/// 1..=32 scalar values from an ASCII allow-list; see
/// `crate::identifier::is_allowed_mesh_name_char` for the exact set: ASCII
/// letters and digits, `-`, `_`, `.`, the path separator `/`, and `:` (a
/// mesh name is never used in a filesystem path, so a mesh name can still
/// be a URL), opening with a letter or a digit
/// (`crate::identifier::is_allowed_mesh_name_first_char`). Review round 2,
/// R6: the owner's decided set. Security assessment E1/H1: an allow-list,
/// not a deny-list, so no non-ASCII script can carry a confusable
/// look-alike of another mesh's name. The newtype is the single
/// validation point — every construction path goes through `new`.
///
/// # Examples
///
/// A mesh name checks its text on the way in, and a random one always passes the check.
///
/// ```
/// use habilis_network_protocol::MeshName;
///
/// let name = MeshName::try_new("chat").expect("a valid name");
/// assert_eq!(name.as_str(), "chat");
///
/// let random = MeshName::random();
/// assert!(MeshName::try_new(random.as_str()).is_ok());
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, ::serde::Serialize)]
#[serde(transparent)]
pub struct MeshName(String);

impl MeshName {
    /// The wrapped string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for MeshName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl FromStr for MeshName {
    type Err = NameError;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Self::try_new(text)
    }
}

/// Why a mesh name was refused: its length, or a character outside the allowed set.
///
/// # Examples
///
/// A rejected mesh name returns an error that says why.
///
/// ```
/// use habilis_network_protocol::MeshName;
///
/// let error = MeshName::try_new("").unwrap_err();
/// assert!(!error.to_string().is_empty());
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
#[must_use]
pub enum NameError {
    /// The name is not the right length.
    Length(usize),
    /// The name has a character outside the alphabet.
    Charset(String),
}

impl fmt::Display for NameError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NameError::Length(len) => {
                write!(
                    formatter,
                    "mesh name must be {}..={} characters, got {len}",
                    identifier::MIN_CHARS,
                    identifier::MAX_CHARS
                )
            }
            NameError::Charset(value) => {
                write!(
                    formatter,
                    "mesh name must be ASCII letters, digits, - _ . / :, opening with a letter \
                     or a digit, got {value:?}"
                )
            }
        }
    }
}

impl error::Error for NameError {}

/// Whether `input` starts with the `http://` or `https://` scheme
/// (case-insensitive, per RFC 3986 — schemes are case-insensitive).
fn is_http_url(input: &str) -> bool {
    let http = input
        .get(..7)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("http://"));
    http || input
        .get(..8)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("https://"))
}

/// Reduce a topic string to the source for its display name: drop a leading URL
/// scheme, and — for an **http(s)** URL — also drop the `?query` and `#fragment`
/// so the name is just host + path. Display-only; the seed still hashes the
/// full string.
fn topic_name_source(trimmed: &str) -> &str {
    let source = strip_url_scheme(trimmed);
    if is_http_url(trimmed) {
        let end = source.find(['?', '#']).unwrap_or(source.len());
        &source[..end]
    } else {
        source
    }
}

/// Drop a leading URL scheme (`https://`, `git+ssh://`, …) from a topic string
/// so the derived name reads cleanly. Only the `<scheme>://` form is stripped,
/// where `scheme` is `[A-Za-z][A-Za-z0-9+.-]*`; anything else (e.g. `note:x`,
/// or a `://` with a non-scheme prefix) is returned unchanged.
fn strip_url_scheme(input: &str) -> &str {
    if let Some(index) = input.find("://") {
        let scheme = &input[..index];
        let mut chars = scheme.chars();
        let first_ok = chars
            .next()
            .is_some_and(|first| first.is_ascii_alphabetic());
        let valid: bool =
            first_ok && chars.all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '+' | '.' | '-'));
        if valid {
            return &input[index + 3..];
        }
    }
    input
}

impl MeshName {
    /// Validate and wrap a mesh name. The single construction path —
    /// every `MeshName` is guaranteed to satisfy the charset/length rules.
    ///
    /// # Errors
    /// Returns [`NameError`] if `value` is empty, longer than 32 scalar
    /// values, has a scalar outside [`identifier::is_allowed_mesh_name_char`], or opens with a
    /// scalar outside [`identifier::is_allowed_mesh_name_first_char`] (review round 2, R6).
    pub fn try_new(value: &str) -> Result<Self, NameError> {
        let value: String = value.to_owned();
        let count = value.chars().count();
        if !(identifier::MIN_CHARS..=identifier::MAX_CHARS).contains(&count) {
            return Err(NameError::Length(count));
        }
        if !value.chars().all(identifier::is_allowed_mesh_name_char) {
            return Err(NameError::Charset(value));
        }
        let Some(first) = value.chars().next() else {
            return Err(NameError::Charset(value));
        };
        if !identifier::is_allowed_mesh_name_first_char(first) {
            return Err(NameError::Charset(value));
        }
        Ok(Self(value))
    }

    /// Generate a random `word-word` mesh name from the curated
    /// wordlist — the same generator nicknames use.
    ///
    /// # Panics
    /// Never in practice: every wordlist pair is a lowercase-ASCII
    /// constant, so selection and validation always succeed.
    #[must_use]
    pub fn random() -> Self {
        Self::try_new(&wordlist::random_pair()).expect("wordlist pair is always a valid mesh name")
    }

    /// Derive a `topic` mesh's display name from its shared string. A leading
    /// URL scheme (`https://`, `git://`, …) is dropped so the name reads
    /// cleanly, and for an http(s) URL the `?query`/`#fragment` are dropped too
    /// (display only — the seed still hashes the full string); then every run
    /// of chars outside the [`identifier::is_allowed_mesh_name_char`]
    /// allow-list becomes a single `-` (leading/trailing suppressed), capped
    /// at [`identifier::MAX_CHARS`] scalar values (an over-long name keeps
    /// the first `MAX_CHARS - 3` and ends in `...`), falling back to `topic`
    /// when nothing valid survives. Path separators `/ \` and the rest of
    /// the URL charset survive verbatim; a non-ASCII script does not.
    /// Deterministic, so every peer passing the same string derives the same
    /// name.
    ///
    /// # Panics
    /// Never: the sanitized string (or the `topic` fallback) is always a valid
    /// name — every kept char is allowed, `-` and `...` are allowed (all
    /// ASCII), and the length is bounded.
    #[must_use]
    pub(crate) fn sanitize_topic(raw: &str) -> Self {
        let mut out = String::new();
        let mut pending_dash = false;
        for ch in topic_name_source(raw.trim()).chars() {
            if !identifier::is_allowed_mesh_name_char(ch) {
                // Any char outside the allow-list (incl. whitespace) → a
                // single `-`; runs collapse and a leading `-` is suppressed.
                // A trailing run leaves `pending_dash` set but is never
                // emitted.
                pending_dash = !out.is_empty();
                continue;
            }
            if pending_dash {
                out.push('-');
                pending_dash = false;
            }
            out.push(ch);
        }

        let chars: Vec<char> = out.chars().collect();
        let name = if chars.len() <= identifier::MAX_CHARS {
            out
        } else {
            // Keep MAX_CHARS - ELLIPSIS.len() scalar values, drop a trailing `-`
            // a mid-run cut may leave, then mark the truncation with the ASCII
            // ellipsis (total <= MAX_CHARS). Security assessment E1/H1: the
            // marker is ASCII, like every other kept char.
            const ELLIPSIS: &str = "...";
            let mut head: String = chars[..identifier::MAX_CHARS - ELLIPSIS.len()]
                .iter()
                .collect();
            while head.ends_with('-') {
                head.pop();
            }
            head.push_str(ELLIPSIS);
            head
        };

        Self::try_new(&name)
            .unwrap_or_else(|_| Self::try_new("topic").expect("`topic` is a valid name"))
    }

    /// The name as bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }

    /// Byte length as a `u8`. `new` bounds the name to `MAX_CHARS`
    /// scalar values (<= `NAME_MAX_BYTES` = 128 bytes), so this never
    /// truncates.
    pub(crate) fn len_u8(&self) -> u8 {
        u8::try_from(self.0.len()).expect("MeshName is <= 128 bytes")
    }
}

#[cfg(test)]
mod tests {
    use super::{MeshName, identifier};

    #[test]
    fn sanitize_topic_passes_through_and_keeps_case() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            MeshName::sanitize_topic("habilis-network").as_str(),
            "habilis-network",
            "a topic string passes through unchanged"
        );
        assert_eq!(
            MeshName::sanitize_topic("Repo").as_str(),
            "Repo",
            "the case of a topic string is preserved"
        );
    }

    #[test]
    fn url_scheme_stripped_and_slashes_kept() {
        let _guard = ::habilis_network_test_tracing::init();
        // The scheme is stripped and the `/`s kept; this URL also exceeds the
        // 32-char name cap, so the tail truncates to `...` (see `MAX_CHARS`).
        assert_eq!(
            MeshName::sanitize_topic("https://github.com/example-org/example-project").as_str(),
            "github.com/example-org/exampl...",
            "a url scheme is stripped and the slashes are kept"
        );
        assert_eq!(
            MeshName::sanitize_topic("git://h/a").as_str(),
            "h/a",
            "a git scheme is stripped to the host and path"
        );
        // Only the `scheme://` form is stripped.
        assert_eq!(
            MeshName::sanitize_topic("note:x").as_str(),
            "note:x",
            "a note scheme is not stripped"
        );
    }

    #[test]
    fn http_url_drops_query_and_fragment() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            MeshName::sanitize_topic(
                "https://github.com/example-org/example-project?tab=readme#install"
            )
            .as_str(),
            "github.com/example-org/exampl...",
            "an http url drops its query and fragment"
        );
        assert_eq!(
            MeshName::sanitize_topic("https://x/p?q=1#f").as_str(),
            "x/p",
            "a url drops its query and fragment"
        );
        assert_eq!(
            MeshName::sanitize_topic("https://x#f").as_str(),
            "x",
            "a url without a path keeps its host"
        );
        // Scheme detection is case-insensitive.
        assert_eq!(
            MeshName::sanitize_topic("HTTP://x?y").as_str(),
            "x",
            "an upper-case http scheme is stripped"
        );
        // Non-http schemes keep the query (scheme-strip only); `?` itself is outside the
        // narrowed allow-list (review round 2, R6) and maps to `-` like any other such char.
        assert_eq!(
            MeshName::sanitize_topic("git://x?y").as_str(),
            "x-y",
            "a git url keeps its query, mapped through the narrowed allow-list"
        );
        // Empty after stripping the query ⇒ the `topic` fallback.
        assert_eq!(
            MeshName::sanitize_topic("https://?q").as_str(),
            "topic",
            "a url without a host falls back to the topic name"
        );
    }

    #[test]
    fn forbidden_runs_collapse_to_single_dash() {
        let _guard = ::habilis_network_test_tracing::init();
        // whitespace, `#`, `<>`, and control collapse to one `-`; leading and
        // trailing suppressed. `/` is NOT forbidden and survives verbatim.
        assert_eq!(
            MeshName::sanitize_topic("my secret gossip").as_str(),
            "my-secret-gossip",
            "a run of spaces collapses to one dash"
        );
        assert_eq!(
            MeshName::sanitize_topic("a#b").as_str(),
            "a-b",
            "a hash collapses to a dash"
        );
        assert_eq!(
            MeshName::sanitize_topic("a\u{0007}b").as_str(),
            "a-b",
            "a control character collapses to a dash"
        );
        assert_eq!(
            MeshName::sanitize_topic("  a/b  ").as_str(),
            "a/b",
            "surrounding spaces and slashes are trimmed"
        );
    }

    #[test]
    fn overlong_name_truncates_with_ellipsis() {
        let _guard = ::habilis_network_test_tracing::init();
        let name = MeshName::sanitize_topic(&"x".repeat(100));
        assert_eq!(
            name.as_str().chars().count(),
            identifier::MAX_CHARS,
            "an overlong name is truncated to the character cap"
        );
        assert!(name.as_str().ends_with("..."), "got {name}");
        // The `...` never lands right after a truncation dash.
        assert!(!name.as_str().ends_with("-..."), "got {name}");
    }

    #[test]
    fn empty_after_filtering_falls_back_to_topic() {
        let _guard = ::habilis_network_test_tracing::init();
        assert_eq!(
            MeshName::sanitize_topic("###  <>").as_str(),
            "topic",
            "a name empty after filtering falls back to topic"
        );
        assert_eq!(
            MeshName::sanitize_topic("https://").as_str(),
            "topic",
            "a url with no host falls back to topic"
        );
    }

    /// Review round 2, R6: the owner's decided set is narrower than an earlier reading of RFC
    /// 3986 URL punctuation had widened it to. This test replaces
    /// `all_url_rfc_chars_except_hash_are_valid_names`, which pinned that wider set (every
    /// RFC 3986 sub/gen-delim and unreserved punctuation mark except `#`) as valid — the exact
    /// set this item narrows away.
    #[test]
    fn only_the_owners_decided_set_is_valid_after_the_first_char() {
        let _guard = ::habilis_network_test_tracing::init();
        // The decided set, after a leading letter so length/first-char rules don't interfere.
        let decided = "a-._/:9";
        assert!(
            MeshName::try_new(decided).is_ok(),
            "the decided set must be a valid mesh name"
        );
        for ch in "-._/:".chars() {
            assert!(
                identifier::is_allowed_mesh_name_char(ch),
                "{ch:?} is in the decided set and must be allowed in a mesh name"
            );
        }
        // Every RFC 3986 punctuation mark this set does not name, plus the display-convention
        // trio, must stay forbidden.
        for ch in [
            '~', '?', '[', ']', '@', '!', '$', '&', '\'', '(', ')', '*', '+', ',', ';', '=', '%',
            '\\', '#', '<', '>',
        ] {
            assert!(
                !identifier::is_allowed_mesh_name_char(ch),
                "{ch:?} must be forbidden in a mesh name"
            );
        }
    }

    /// Review round 2, R6: none of `- _ . / :` may open a mesh name, even though each is
    /// allowed elsewhere in one.
    #[test]
    fn a_mesh_name_must_open_with_a_letter_or_a_digit() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            MeshName::try_new("9chat").is_ok(),
            "a name opening with a digit is valid"
        );
        for opener in ['-', '_', '.', '/', ':'] {
            let name = format!("{opener}chat");
            assert!(
                MeshName::try_new(&name).is_err(),
                "a name opening with {opener:?} must be refused, got {name:?}"
            );
        }
    }

    /// Review round 2, R6: narrowing the allow-list must not break the common case
    /// `sanitize_topic` exists for — a plain URL still gives a valid, readable name.
    #[test]
    fn a_url_topic_still_gives_a_valid_name_after_the_narrowed_set() {
        let _guard = ::habilis_network_test_tracing::init();
        let name = MeshName::sanitize_topic("https://github.com/example-org/example-project");
        assert_eq!(
            name.as_str(),
            "github.com/example-org/exampl...",
            "a url topic still sanitizes the same way under the narrowed set"
        );
        assert!(
            MeshName::try_new(name.as_str()).is_ok(),
            "the sanitized url name must itself be a valid mesh name"
        );
    }

    #[test]
    fn a_non_ascii_script_is_forbidden_in_a_mesh_name() {
        let _guard = ::habilis_network_test_tracing::init();
        // Security assessment E1/H1: a mesh name is an ASCII allow-list, so a
        // non-ASCII confusable look-alike of another mesh's name is refused
        // rather than reasoned about case by case.
        for ch in ['а', 'е', '\u{202E}', '\u{200E}', 'Ω', '中'] {
            assert!(
                !identifier::is_allowed_mesh_name_char(ch),
                "{ch:?} must be forbidden in a mesh name"
            );
        }
        assert!(
            MeshName::try_new("chаt").is_err(),
            "a Cyrillic 'а' confusable of the Latin 'a' must be refused"
        );
        assert_eq!(
            MeshName::sanitize_topic("chаt").as_str(),
            "ch-t",
            "a topic name with a confusable script falls back to a dash, not the raw script"
        );
    }
}
