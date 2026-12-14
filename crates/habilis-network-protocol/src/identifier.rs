//! Shared validation for human identifiers (`Nickname`, `MeshName`).
//!
//! A [`Nickname`](crate::Nickname) is an allow-list ([`is_allowed_nickname_char`]):
//! ASCII letters, digits, `-`, `_`, `.`. It is embedded raw in the
//! per-member filenames (`transport::ipc` builds `<prefix>/<nick>.ipc.sock`,
//! and the log/state files mirror it) and in the `<nick>` display
//! convention, so nothing outside that set reaches a path, a terminal, or
//! `--output json` unexamined.
//!
//! A [`MeshName`](crate::meshes::MeshName) is also an allow-list
//! ([`is_allowed_mesh_name_char`]), for the same reason as a nickname: any
//! non-ASCII script lets a mesh name carry a confusable look-alike of
//! another mesh's name (security assessment E1/H1). Review round 2, R6: the
//! set is ASCII letters, digits, `- _ . / :`, with the first scalar a
//! letter or a digit. Narrower than a first reading of RFC 3986 URL
//! punctuation might suggest — that wider set (`~ ? [ ] @ ! $ & ' ( ) * +
//! , ; = %`, on top of the above) was the owner's decision before this
//! review, not the one that applies now.

/// Minimum identifier length in Unicode scalar values.
pub(super) const MIN_CHARS: usize = 1;

/// Maximum identifier length in Unicode scalar values.
pub(super) const MAX_CHARS: usize = 32;

/// Allowed in a [`MeshName`](crate::meshes::MeshName): ASCII letters and
/// digits, `-`, `_`, `.`, the path separator `/`, and `:` (review round 2,
/// R6, the owner's decided set — a mesh name may be a URL, and is never
/// embedded in a filesystem path, but is otherwise narrow on the same
/// reasoning as [`is_allowed_nickname_char`]). An allow-list, not a
/// deny-list (security assessment E1/H1): every scalar not named here —
/// control, whitespace, bidi-control, a confusable look-alike, any
/// non-ASCII script, and every RFC 3986 punctuation mark this set does not
/// name (`~ ? [ ] @ ! $ & ' ( ) * + , ; = % \ # < >`) — is refused rather
/// than reasoned about case by case.
pub(super) fn is_allowed_mesh_name_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.' | '/' | ':')
}

/// Whether `ch` is allowed as a [`MeshName`](crate::meshes::MeshName)'s first scalar: a letter or
/// a digit (review round 2, R6) — none of `- _ . / :` may open a name, even though each is
/// allowed elsewhere in it.
pub(super) fn is_allowed_mesh_name_first_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric()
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
