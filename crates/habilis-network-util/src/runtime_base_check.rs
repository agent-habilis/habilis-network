use std::io;

/// What [`check_runtime_base`](crate::check_runtime_base) found at the runtime base.
///
/// The enum is `non_exhaustive`: a caller that matches it must refuse a result
/// it does not know, not trust it.
#[derive(Debug)]
#[non_exhaustive]
pub enum RuntimeBaseCheck {
    /// A directory of this user that no other user can write to. Its mode is
    /// `0700` as a daemon makes it, or `0755` as `create_dir_all` makes it.
    Private,
    /// Nothing is at the base, so no daemon of this user has run there.
    Absent,
    /// Something is at the base that a client must not trust: a link, a file, a
    /// directory of another user, or a directory that group or other users can
    /// write to. The error says which.
    Refused(io::Error),
}
