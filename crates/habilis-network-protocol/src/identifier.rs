//! Shared validation for human identifiers (`Nickname`, `MeshName`).
//! "Safe UTF-8" means any scalar from any script (letters, marks,
//! numbers, symbols, emoji) except:
//!
//! - control characters and whitespace — unsafe to embed raw in the
//!   per-member filenames or in line-oriented output (logs, `--output json`);
//! - the Unicode `Bidi_Control` set (text-reordering Trojan-Source
//!   class, e.g. U+202E), which can disguise how a name renders;
//! - `<` `>` `#`, reserved for the prose display conventions `<nick>`
//!   and `#mesh`.
//!
//! The two types differ on the **path separators** `/` `\`. A `Nickname`
//! forbids them ([`is_forbidden`]) because it is embedded raw in the
//! per-member filenames (`transport::ipc` builds `<prefix>/<nick>.ipc.sock`,
//! and the log/state files mirror it), and clients recompute those paths — a
//! `/` would break the socket. A `MeshName` is never in a path (paths key on
//! the base58 mesh-id prefix), so it allows `/ \` ([`is_forbidden_mesh_name`])
//! and may be a URL.
//!
//! This is not a full confusables/invisibles defense. Other
//! default-ignorable scalars such as U+200B ZWSP stay allowed, because
//! a blanket invisibles filter would also reject legitimate emoji
//! joiners (ZWJ/ZWNJ, U+200C/U+200D) and variation selectors.

/// Minimum identifier length in Unicode scalar values.
pub(super) const MIN_CHARS: usize = 1;

/// Maximum identifier length in Unicode scalar values.
pub(super) const MAX_CHARS: usize = 32;

/// Forbidden in a [`MeshName`](crate::meshes::MeshName): control,
/// whitespace, bidi-control, and the display-reserved `< > #`. Unlike a
/// nickname, a mesh name is never embedded in a filesystem path, so the path
/// separators `/ \` are allowed — a mesh name may be a URL.
pub(super) fn is_forbidden_mesh_name(ch: char) -> bool {
    ch.is_control() || ch.is_whitespace() || is_bidi_control(ch) || matches!(ch, '<' | '>' | '#')
}

/// Forbidden in a [`Nickname`](crate::Nickname): the mesh-name rule
/// plus the path separators `/ \`, the shell metacharacters, and the extra
/// zero-width scalars ([`is_shell_metachar`], [`is_extra_zero_width`]). A
/// nickname is embedded raw in the per-member filenames
/// (`<prefix>/<nick>.ipc.sock`, `<nick>.tracing.log`, `<nick>.state.json`),
/// and clients recompute those paths to reach the daemon, so a path
/// separator would break the socket bind/connect. Unlike a `MeshName`,
/// a nickname is never a URL, so there is no RFC 3986 charset to keep: the
/// shell metacharacters are forbidden outright.
pub(super) fn is_forbidden(ch: char) -> bool {
    is_forbidden_mesh_name(ch)
        || matches!(ch, '/' | '\\')
        || is_shell_metachar(ch)
        || is_extra_zero_width(ch)
}

/// Characters a shell gives syntactic meaning to: expansion (`$`), grouping
/// (`( ) { }`), command separation (`; | &`), quoting (`"`, `'`, a
/// backtick), globbing (`* ?`), history/negation (`! ~`), and assignment
/// (`=`). A nickname that
/// a script embeds unescaped in a command line must not be mistaken for any
/// of this.
fn is_shell_metachar(ch: char) -> bool {
    matches!(
        ch,
        '$' | '('
            | ')'
            | ';'
            | '|'
            | '&'
            | '"'
            | '\''
            | '{'
            | '}'
            | '`'
            | '*'
            | '?'
            | '!'
            | '~'
            | '='
    )
}

/// Zero-width scalars with no joining role, unlike ZWJ/ZWNJ
/// (U+200C/U+200D), which stay allowed for emoji sequences: zero width
/// space (U+200B), word joiner (U+2060), and zero width no-break space /
/// BOM (U+FEFF). Left unchecked, one of these can hide a forbidden
/// character inside what displays as a plain nickname.
fn is_extra_zero_width(ch: char) -> bool {
    matches!(ch, '\u{200B}' | '\u{2060}' | '\u{FEFF}')
}

/// The Unicode `Bidi_Control` set: invisible scalars that reorder
/// surrounding text and can disguise how a name renders in a terminal
/// or filename. ZWJ/ZWNJ (U+200C/U+200D) are not in this set; they are
/// needed for emoji sequences and several scripts.
fn is_bidi_control(ch: char) -> bool {
    matches!(ch,
        '\u{061C}'                // ALM (Arabic Letter Mark)
        | '\u{200E}' | '\u{200F}' // LRM, RLM
        | '\u{202A}'..='\u{202E}' // LRE, RLE, PDF, LRO, RLO
        | '\u{2066}'..='\u{2069}' // LRI, RLI, FSI, PDI
    )
}
