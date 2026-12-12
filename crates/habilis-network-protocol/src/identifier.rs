//! Shared validation for human identifiers (`Nickname`, `MeshName`).
//!
//! A [`Nickname`](crate::Nickname) is an allow-list ([`is_allowed_nickname_char`]):
//! ASCII letters, digits, `-`, `_`, `.`. It is embedded raw in the
//! per-member filenames (`transport::ipc` builds `<prefix>/<nick>.ipc.sock`,
//! and the log/state files mirror it) and in the `<nick>` display
//! convention, so nothing outside that set reaches a path, a terminal, or
//! `--output json` unexamined.
//!
//! A [`MeshName`](crate::meshes::MeshName) still uses the older deny-list
//! ([`is_forbidden_mesh_name`]): control characters, whitespace, the
//! Unicode `Bidi_Control` set (text-reordering Trojan-Source class, e.g.
//! U+202E), and `< > #` (reserved for `<nick>`/`#mesh`). A mesh name is
//! never in a path and may be a URL (`MeshName::sanitize_topic`), so it
//! keeps the wider charset, including the path separators `/ \`.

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

/// Allowed in a [`Nickname`](crate::Nickname): ASCII letters, digits, `-`,
/// `_`, `.`. An allow-list, not a deny-list: a nickname is embedded raw in
/// the per-member filenames (`<prefix>/<nick>.ipc.sock`,
/// `<nick>.tracing.log`, `<nick>.state.json`), surfaced in `--output json`
/// and the `<nick>` display convention, and compared across peers, so every
/// scalar not named here — a path separator, a shell metacharacter, a
/// zero-width or bidi-control scalar, a confusable look-alike, any
/// non-ASCII script — is refused rather than reasoned about case by case.
pub(super) fn is_allowed_nickname_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.')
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
